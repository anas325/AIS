# AIS Maritime Pipeline – Combined Documentation

---

<!-- Source: ingestion/doc.md -->

# Ingestion

Gets data into the platform: live AIS messages into Kafka, and (planned) reference data into bronze.

## Status

| Component | Path | State |
| --- | --- | --- |
| Producer (AIS websocket -> Kafka) | `producer/main.py` | Implemented, not yet run against a live broker/stream |
| Producer message schema | `producer/schemas.py` | Planned |
| Producer Dockerfile | `producer/Dockerfile` | Planned |
| Consumer (Kafka -> bronze Delta) | `consumer/main.py`, `consumer/Dockerfile` | Implemented; tested end to end against local Kafka + MinIO |
| Batch loader: ports (WPI, UN/LOCODE -> bronze) | `batch/ports.py` | Implemented; run live |
| Batch loader: marine weather (Open-Meteo -> bronze) | `batch/weather.py` | Implemented; run live |
| Batch shared helpers (bronze writer, HTTP retry) | `batch/common.py` | Implemented |

## Producer

`producer/main.py` connects to `wss://stream.aisstream.io/v0/stream`, sends a subscription containing the API key, and publishes every message it receives to a Kafka topic.

### Behaviour

- **Payload:** the raw JSON string from aisstream is published unchanged as the Kafka value (bronze stays raw).
- **Key:** `MetaData.MMSI` of the message, so all messages for one vessel go to the same partition and stay ordered. If a message has no MMSI or is not valid JSON, it is published with no key.
- **Stream errors:** if aisstream sends an `{"error": ...}` message (e.g. invalid API key), the producer raises and stops.
- **Reconnect:** on a dropped connection (`ConnectionClosed` or `OSError`) it reconnects with exponential backoff, 1s doubling up to 60s; the backoff resets after a successful connection.
- **Delivery:** idempotent producer, `acks=all`, `lz4` compression, `linger.ms=50`. Failed deliveries are logged. If the local queue is full it polls until space frees up.
- **Shutdown:** SIGINT/SIGTERM stops the stream, then flushes pending messages (15s timeout) and warns if any were not delivered.
- **Logging:** logs a count every 1000 messages.

### Configuration

Read from environment variables, or from `ingestion/.env` (loaded with python-dotenv).

| Variable | Default | Purpose |
| --- | --- | --- |
| `AIS_API_KEY` | required | aisstream.io API key |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Use `kafka:29092` from inside compose |
| `KAFKA_TOPIC` | `ais.raw` | Destination topic |
| `AIS_BOUNDING_BOXES` | whole world | JSON, e.g. `[[[-90,-180],[90,180]]]` |
| `AIS_MESSAGE_TYPES` | all | Comma-separated filter, e.g. `PositionReport,ShipStaticData` |

### Running

Needs the Kafka stack up and topic `ais.raw` created (auto topic creation is off; `kafka-init` in `docker-compose.yml` creates it).

```bash
docker compose up -d kafka kafka-init
uv run python ingestion/producer/main.py
```

### Known gaps

- The producer publishes whatever it receives, including non-JSON; the consumer diverts invalid messages to `ais.dlq`.
- The whole-world default subscription is high volume; use a bounding box or message-type filter while developing.
- No tests yet (`tests/unit` for parsing, `tests/integration` for producer -> Kafka).

## Consumer

`consumer/main.py` reads `ais.raw` and appends raw messages to a Delta table on MinIO (`s3://bronze/ais_raw`), written with `deltalake` (delta-rs), so no Spark is needed for this hop.

### Bronze table schema

| Column | Type | Notes |
| --- | --- | --- |
| `kafka_topic`, `kafka_partition`, `kafka_offset` | string, int32, int64 | Provenance; unique per message |
| `kafka_timestamp` | timestamp (UTC) | Kafka message timestamp |
| `kafka_key` | string, nullable | MMSI as set by the producer |
| `payload` | string | The AIS message exactly as received (raw JSON) |
| `ingested_at` | timestamp (UTC) | When the consumer processed it |
| `ingest_date` | string `YYYY-MM-DD` | Partition column (UTC) |

### Behaviour

- **Batching:** buffers messages and writes one Delta commit per `BATCH_SIZE` messages or every `FLUSH_INTERVAL_SECONDS`, whichever comes first. Each commit writes at least one Parquet file per `ingest_date`, so very small intervals create many small files (compact later).
- **Delivery: at-least-once.** Offsets are committed manually, only after the Delta write succeeds. A crash between the write and the commit can duplicate rows; dedupe on `(kafka_topic, kafka_partition, kafka_offset)` in silver.
- **DLQ:** a message whose value is not valid JSON is not written to bronze; it is published to `ais.dlq` with headers `error=invalid_json`, `source_topic`, `source_partition`, `source_offset`, and its offset is still committed.
- **Shutdown / rebalance:** SIGINT/SIGTERM and partition revocation flush the pending batch before committing and exiting.
- **Offsets:** consumer group `ais-bronze-consumer`, `auto.offset.reset=earliest`.
- **Writer lock:** `AWS_S3_ALLOW_UNSAFE_RENAME=true` is set because there is no DynamoDB lock table, so run **one consumer instance only** per table.

### Configuration

Env vars, or `.env` at the repo root / `ingestion/.env`.

| Variable | Default | Purpose |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | `kafka:29092` inside compose |
| `KAFKA_TOPIC` / `KAFKA_DLQ_TOPIC` | `ais.raw` / `ais.dlq` | |
| `KAFKA_GROUP_ID` | `ais-bronze-consumer` | |
| `BRONZE_TABLE_URI` | `s3://bronze/ais_raw` | |
| `S3_ENDPOINT` | `http://localhost:9000` | `http://minio:9000` inside compose |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD` | required | S3 credentials |
| `BATCH_SIZE` | `5000` | Messages per write |
| `FLUSH_INTERVAL_SECONDS` | `30` | Max time before writing a partial batch |

### Running

Needs Kafka, `kafka-init`, MinIO and `minio-init` up.

```bash
uv run python ingestion/consumer/main.py            # locally
docker compose --profile apps up -d consumer         # in compose (opt-in profile)
```

### Notes and known gaps

- **No pyarrow:** it is deliberately not a dependency. The table is built with `arro3-core`, which `deltalake` 1.x accepts directly (pyarrow's DLLs are blocked by Application Control on the dev machine).
- Unit tests: `tests/unit/test_consumer.py` (record mapping, JSON validation, schema). No automated integration test yet; the end-to-end check was done manually.
- No metrics exposed to Prometheus yet (lag is visible via `kafka-exporter`).
- The compose service is untested at runtime; the image builds and imports.

## Batch loaders

Reference data pulled on demand (later scheduled by Airflow's `ingest_reference_data` DAG) into bronze Delta tables on MinIO. Run manually for now:

```bash
uv run python ingestion/batch/ports.py [wpi|locode|all]   # default: all
uv run python ingestion/batch/weather.py                   # needs ports_wpi loaded first
```

### Bronze table shape (all batch tables)

Raw, append-only snapshots, same shape everywhere (`batch/common.py`):

| Column | Notes |
| --- | --- |
| `source` | `wpi`, `unlocode`, `open-meteo-marine` |
| `record_key` | Natural key within the source |
| `payload` | The record as received, JSON-encoded |
| `fetched_at` | Snapshot time; identical for every row of one run |
| `ingest_date` | Partition column, `YYYY-MM-DD` UTC |

Each run **appends a full snapshot**; the latest snapshot is the rows with `max(fetched_at)`. Silver/dbt should read the latest (or keep history deliberately). Re-running on the same day adds another snapshot.

### Ports (`ports.py`)

| Table | Source | Records | Key |
| --- | --- | --- | --- |
| `bronze/ports_wpi` | NGA World Port Index via an ArcGIS FeatureServer mirror (paginated, 109 attributes per port incl. `UN_LOCODE`, `Harbor_Size`, `Latitude`, `Longitude`, depths, facilities) | 3,807 | WPI port number |
| `bronze/ports_unlocode` | UN/LOCODE code list, CSV from the DataHub mirror | 116,476 | country + location, e.g. `NLRTM` (country-header rows with no location get `XX:rowN`) |

Config: `WPI_URL`, `LOCODE_URL`.

Caveats:
- **WPI is a mirror, not the official feed.** The official NGA download (msi.nga.mil) redirected/503'd when tried, so no official URL is wired in. The mirror's service is named `WPI_Ports2017` but its edit date is recent; the real edition is **unverified**. Point `WPI_URL` at a better source if you find one.
- The DataHub LOCODE copy is not an official UNECE release and its licence is unclear.

### Weather (`weather.py`)

Open-Meteo Marine API (free, no key) -> `bronze/weather_marine`, one record per location per run: the full hourly forecast response plus requested coordinates (`record_key` = location id).

- Variables: wave height/direction/period, swell height/direction/period, wind-wave height, ocean current velocity/direction, sea surface temperature.
- Locations: Large-harbour ports from the latest `ports_wpi` snapshot (174 of them), or `WEATHER_LOCATIONS` JSON `[{"id","lat","lon"}]`. Coordinates are batched (50 per request) with a 0.5s pause between requests.
- Config: `WEATHER_LOCATIONS`, `WEATHER_HARBOR_SIZES` (default `Large`), `WEATHER_MAX_LOCATIONS` (100), `WEATHER_FORECAST_DAYS` (7), `WEATHER_BATCH_SIZE` (50), `OPEN_METEO_MARINE_URL`.
- **Inland and river ports return all-null values**: Open-Meteo has no marine grid cell there. In a live run of 20 large ports, 8 were all-null (e.g. Montreal). Bronze keeps them raw; filter in silver, or pick locations differently (nearest sea point, or offshore approach points).
- Each run appends a new snapshot, so repeated runs build a forecast history.

### Batch notes and known gaps

- Unit tests: `tests/unit/test_batch.py` (row building, key logic, location selection, response pairing). The live run against the real APIs and MinIO was done manually.
- Same single-writer caveat as the consumer: no DynamoDB lock table, so do not run two loaders against the same table at once.
- Not yet scheduled; no Airflow DAG, no Dockerfile for the loaders.
- Not loaded yet: MID-to-country and AIS ship-type seeds, OpenSanctions, EEZ polygons, NDBC/CO-OPS observations.

## Dependencies

`websockets`, `confluent-kafka`, `python-dotenv`, `deltalake`, `arro3-core`, `httpx`; `pytest` as a dev dependency (declared in the root `pyproject.toml`).

---

<!-- Source: batch/doc.md -->

# Batch (Spark jobs)

Spark batch jobs that transform lake layers. Not to be confused with `ingestion/batch/`, which pulls reference data from APIs into bronze.

## Status

| Component | Path | State |
| --- | --- | --- |
| Silver transformations (pure DataFrame functions) | `spark_jobs/silver_transforms.py` | Implemented; 13 Spark unit tests pass |
| Bronze -> silver job | `spark_jobs/bronze_to_silver.py` | Implemented; **only partly verified live** (see below) |
| Compose job service | `docker-compose.yml`, service `bronze-to-silver`, profile `jobs` | Implemented |
| Silver -> gold | | Planned (dbt + Airflow `silver_to_gold`) |

## Silver tables

Delta tables in `s3a://silver/`. Silver is typed, cleaned and deduplicated; bad AIS rows are quarantined, never silently dropped.

| Table | Source | Grain / key | Partition | Load |
| --- | --- | --- | --- | --- |
| `ais_positions` | `ais_raw`: `PositionReport`, `StandardClassBPositionReport`, `ExtendedClassBPositionReport` | one row per Kafka message, `(kafka_topic, kafka_partition, kafka_offset)` | `event_date` | incremental |
| `ais_static` | `ais_raw`: `ShipStaticData`, `StaticDataReport` | one row per message, same key | `event_date` | incremental |
| `ais_quarantine` | rejected `ais_raw` rows, with raw `payload` and `reason` | same key | `rejected_date` | incremental |
| `ports` | `ports_wpi` latest snapshot | `port_id` (WPI number) | none | full refresh |
| `locodes` | `ports_unlocode` latest snapshot | `locode` (country + location) | none | full refresh |
| `weather_marine_hourly` | `weather_marine` snapshots | `(port_id, valid_time, forecast_issued_at)` | `forecast_date` | incremental per snapshot |
| `_run_state` | | one row: AIS watermark | none | overwritten each run |

### AIS cleaning rules

- **Sentinels to null** (ITU-R M.1371 "not available"): SOG 102.3 and above, COG 360 and above, heading 511, rate of turn -128, nav status 15, report second 60 and above. Real values are kept.
- **Text:** AIS `@` padding is removed, text is trimmed, empty strings become null.
- **Static fields:** IMO must be 7 digits, else null. Ship type 1-99. Dimensions are `length_m = A+B`, `beam_m = C+D`, with 0 meaning null. Draught 0 means null. ETA is `MM-DD HH:MM` and null when any part is unavailable (month 0, hour 24, minute 60).
- **Class B static (message 24)** arrives in two parts: part A has the name, part B the call sign, type and dimensions. Each message is a row with `static_part` A or B and nulls for what it does not carry. Take the latest non-null per MMSI downstream (planned `dim_vessel`).
- **Event time** is `MetaData.time_utc` truncated to microseconds.
- **Quarantine reasons:** `invalid_mmsi` (ship MMSIs are 200000000-799999999; base stations, SAR aircraft, AtoN, AIS-SART and test values are rejected), `missing_event_time`, `invalid_position` (null, out of range, lat 91 / lon 181, or exactly 0,0), `unparseable_json` (not JSON, or JSON with no `MessageType`).
- **Not modelled** (skipped, counted in the run log, not quarantined): any other message type, e.g. `SubscriptionConfirmation`. Add a type by extending `silver_transforms.py`.

### Reference tables

- `ports`: 25 typed columns from the WPI. `UN_LOCODE` is normalised (`US HOU` to `USHOU`). `Unknown` becomes null, and 0 in depth or max-vessel fields becomes null. Yes/No flags (`pilotage_compulsory`, `has_vts`, `has_container_facility`, `has_oil_terminal`, `has_lng_terminal`) are true/false, and **null when the source says Unknown**. The source repeats a couple of port numbers, so the lowest `OBJECTID` wins. `country_name` is a name, not a code (the source column is misnamed `Country_Code`).
- `locodes`: country header rows (no location) are dropped. `lat`/`lon` are parsed from `DDMM[NS] DDDMM[EW]`. Function flags: `is_port`, `is_rail`, `is_road`, `is_airport`, `is_postal`, `is_multimodal`, `is_fixed_transport`, `is_border_crossing`.
- `weather_marine_hourly`: the forecast arrays are exploded to one row per hour, with `lead_hours` relative to the issue time. Hours where every measure is null are dropped, which removes inland and river ports. Units are in the column names (`current_speed_kmh`).

## Incremental design and idempotency

- AIS reads bronze from `watermark - lookback` (default 1 hour). The watermark is the max `ingested_at` processed, stored in `_run_state` and written **last**.
- Writes are Delta `MERGE ... WHEN NOT MATCHED THEN INSERT` on the Kafka coordinates, with the partition values in the merge condition so only those partitions are scanned. Re-runs, the lookback overlap, and a crash between the table writes and the watermark update are all safe.
- `--full-refresh` ignores the watermark and re-reads all of bronze (the merge still prevents duplicates).
- Weather only processes snapshots newer than the latest `forecast_issued_at` in silver.
- The watermark is handled as a formatted string and Spark expressions, never a Python `datetime`, to avoid timezone drift between the driver and Spark.

## Running

```bash
docker compose --profile jobs run --rm bronze-to-silver                       # everything
docker compose --profile jobs run --rm bronze-to-silver --only ais            # subset: ais,ports,locodes,weather
docker compose --profile jobs run --rm bronze-to-silver --full-refresh
```

The driver runs in the job container and executes on the compose cluster (`spark-master` + `spark-worker`). The cluster images have no Delta or S3 jars, so `--packages` ships `delta-spark` and `hadoop-aws` from the driver (cached in the shared `jupyter-ivy` volume; the first run downloads about 280 MB). S3 credentials come from `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

Constraints:
- The worker has 2 cores, and the job requests both. **Do not run it while a cluster-mode notebook is open** (they also share fixed driver ports 7001/7002).
- Job code must stay **Python 3.8 compatible** (the Spark image's Python) and must not use Python UDFs. Use `from __future__ import annotations` and built-in Spark functions.

## Tests

`tests/unit/test_silver_transforms.py` has 13 tests covering sentinel handling, rejects and reasons, class A/B positions, static data parts, ETA and text cleaning, unparseable and unhandled messages, WPI typing and dedupe, LOCODE coordinates and flags, and weather explode. They need Java and PySpark, so they skip on the dev host and run in the Jupyter container:

```bash
docker compose --profile notebooks run --rm --no-deps jupyter \
  python3 -m pytest /workspace/tests/unit/test_silver_transforms.py -q
```

The container mounts `./batch` and `./tests` read-only for this. The tests found and fixed a real bug: `from_json` returns a struct of nulls (not null) for malformed JSON, so garbage payloads were being silently dropped instead of quarantined.

## Verification status (be honest about this)

- **Verified live on the cluster (first run, 14,806 bronze rows):** the AIS path ran end to end: `ais_positions` +8,934, `ais_static` +5,841, `ais_quarantine` +29, `SubscriptionConfirmation` x2 skipped (8,934 + 5,841 + 29 + 2 = 14,806), and the watermark was written. That run used the code *before* the `unparseable` fix above.
- **Not verified live:** the `ports`, `locodes` and `weather_marine_hourly` steps (the machine went to sleep and the executor was lost during that run), the incremental re-run path end to end (a second attempt was killed by a Docker connection error after reading the rows), and the `unparseable` fix. All the transformation logic is covered by the unit tests; the I/O wiring for these paths is not.
- The quarantine reasons for the 29 rejected rows were not inspected.

## Known gaps

- Run the job once end to end and check the silver tables (a `01_silver_checks` notebook is the natural follow-up).
- Not scheduled; no Airflow DAG yet.
- Silver is append-only per message. There is no vessel dimension (latest non-null static attributes per MMSI) yet; that belongs in dbt `dim_vessel`.
- `ExtendedClassBPositionReport` also carries a name, ship type and dimensions; only the position is used.
- AIS volume is small now; for large volumes consider `OPTIMIZE`/compaction, since each run adds small files.

---

<!-- Source: infra/doc.md -->

# Infra

Configuration for the supporting services defined in the root `docker-compose.yml`.

## Components

| Path | Purpose | State |
| --- | --- | --- |
| `kafka/` | Topic configs (`ais.raw`, `ais.dlq`) | Topics are currently created inline by the `kafka-init` service in compose; this folder is not used yet |
| `postgres/init.sql` | Runs once on first start: creates the `airflow` database and the `serving` and `analytics` schemas in `ais` | Implemented |
| `pgadmin/servers.json` | Pre-registers the "AIS Postgres" server in pgAdmin (host `postgres`, db `ais`, user `ais`) | Implemented |
| `prometheus/prometheus.yml` | Scrapes Prometheus itself and `kafka-exporter:9308` | Implemented, minimal |
| `grafana/provisioning/` | Data sources (Prometheus, Postgres serving DB) and dashboard provider | Implemented |
| `grafana/dashboards/` | Dashboard JSON committed to git | Empty |

## Postgres client (pgAdmin)

Web UI at http://localhost:5050, run in single-user mode (no login screen). The "AIS Postgres" server is pre-registered; enter the value of `POSTGRES_PASSWORD` on first connect. If you change `POSTGRES_USER` in `.env`, update `Username` in `pgadmin/servers.json`.

Variables: `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD`, `PGADMIN_PORT` (see `.env.example`).

## Jupyter (notebooks)

`jupyter/Dockerfile` builds the opt-in `jupyter` service (profile `notebooks`): `apache/spark:3.5.3` + PySpark 3.5.3 + Delta 3.2.1 + JupyterLab, acting as the driver for the compose Spark cluster (`spark://spark-master:7077`, fixed in the notebook; there is no local-mode option) and reading MinIO over S3A. See `notebooks/doc.md`. Variables: `JUPYTER_PORT`, `JUPYTER_TOKEN`. The `.ivy2` directory is created in the image so the `jupyter-ivy` volume inherits `spark` ownership (without it Spark cannot cache packages).

## Spark job service (`bronze-to-silver`)

Opt-in one-shot service in `docker-compose.yml` (profile `jobs`) using `apache/spark:3.5.3`: it runs `spark-submit` in client mode against `spark://spark-master:7077` with `--packages` for Delta and hadoop-aws, mounts `./batch` read-only and shares the `jupyter-ivy` volume as the Ivy cache (`/ivy`). Driver ports are fixed (7001/7002), so it cannot run alongside a cluster-mode notebook. See `batch/doc.md`.

## Known gaps

- `init.sql` only runs on a fresh `postgres-data` volume; schema changes need a migration or `docker compose down -v`.
- Serving-layer tables are not defined yet.
- The Postgres username in `servers.json` is hardcoded to `ais`.

---

<!-- Source: notebooks/doc.md -->

# Notebooks

Interactive exploration of the lakehouse with PySpark. Notebooks are read-only checks; they never write to the lake.

## Running

The notebook is the Spark **driver**, running in a Jupyter container (the host has no Java/PySpark), and its jobs execute on the compose cluster (`spark-master` + `spark-worker`, `spark://spark-master:7077`). The image (`infra/jupyter/Dockerfile`) is `apache/spark:3.5.3` plus `pyspark==3.5.3`, `delta-spark==3.2.1` and JupyterLab, so driver and cluster share the same Spark and Python (3.8) versions.

The cluster images have no Delta or S3 jars. The driver resolves `delta-spark` and `hadoop-aws` (about 280 MB, mostly the AWS SDK) from Maven Central into the `jupyter-ivy` volume and ships them to the executors, so the cluster needs no changes. Notebooks always use the cluster; there is no local-mode option.

Driver networking: executors connect back to the driver, so the notebook sets `spark.driver.host` to the container IP and pins `spark.driver.port=7001` / `spark.blockManager.port=7002` (reachable inside the compose network; not published to the host). It requests 2 cores and 1 GB per executor to fit the worker (2 cores, 2 GB).

```bash
docker compose --profile notebooks up -d jupyter   # then open http://localhost:8888
```

Login token is `JUPYTER_TOKEN` (default `ais-dev`; see `.env.example`). The port is bound to `127.0.0.1` only. `./notebooks` is mounted at `/workspace/notebooks`, so edits persist on the host.

Headless run (useful as a smoke test; verified on the cluster, completes in about 70 s once the jars are cached):

```bash
docker compose --profile notebooks run --rm --no-deps jupyter \
  jupyter nbconvert --to markdown --execute --stdout notebooks/00_exploration.ipynb
```

## Notebooks

| Notebook | Purpose |
| --- | --- |
| `00_exploration.ipynb` | Health checks for the bronze tables: inventory (rows, Delta version, files, size, partitions); `ais_raw` volume per day and Kafka partition, message-type mix, duplicates, Kafka-to-bronze latency, chattiest MMSIs, latest messages; `ports_wpi` / `ports_unlocode` snapshots, harbour sizes, countries, missing UN/LOCODE and coordinates; `weather_marine` coverage (all-null inland ports) with the highest forecast waves per port. Tables that are not loaded yet are skipped with a message. |

## Conventions

- Keep notebooks committed **without outputs** (clear before committing); the data in them is local and changes constantly.
- Reads go through Spark's Delta reader on `s3a://bronze/<table>`. Batch tables hold append-only snapshots, so use the `latest_snapshot()` helper (max `fetched_at`) unless you want history.
- The session config (Delta extension, S3A to MinIO with path-style access) is the one cell to copy into new notebooks; credentials come from the container's `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`.

## Findings from the first run (2026-11-14)

- `ais_raw`: about 14.8k rows over 6 partitions, 0 duplicates. **Latency averaged ~55 minutes** because the consumer was started long after the producer and was draining a backlog, so this metric measures backlog, not steady-state delay.
- `ais_raw` contains 2 `SubscriptionConfirmation` messages (one per producer connection). They are control messages, not AIS data, and should be filtered or routed away.
- `ports_wpi`: 3,807 ports per snapshot but **only 3,805 distinct `record_key`s**, so two WPI port numbers appear twice in the source. 459 ports have no UN/LOCODE; all have coordinates.
- `weather_marine`: 20 of 100 large-harbour locations are all-null (inland or river ports).
- Batch tables already hold more than one snapshot each (re-runs append), which is why `latest_snapshot()` matters.

## Known gaps

- Only one notebook at a time can hold the worker's 2 cores; a second Spark session (including the `bronze-to-silver` job) will wait for resources. Stop sessions with `spark.stop()` (last cell).
- The driver ports (7001/7002) are fixed, so two concurrent cluster-mode notebooks will collide.
- Package jars are fetched from Maven Central at runtime, so the first run needs internet access.
- No notebooks yet for silver/gold or the serving DB.
- The Jupyter container also mounts `./batch` and `./tests` read-only, so `silver_transforms` can be imported in a notebook and the Spark unit tests run there (see `batch/doc.md`).
