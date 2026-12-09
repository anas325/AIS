# Ingestion

Gets data into the platform: live AIS messages into Kafka, and (planned) reference data into bronze.

## Status

| Component | Path | State |
| --- | --- | --- |
| Producer (AIS websocket -> Kafka) | `producer/main.py` | Implemented, not yet run against a live broker/stream |
| Producer message schema | `producer/schemas.py` | Planned |
| Producer Dockerfile + compose service | `producer/Dockerfile`, service `producer` (profile `apps`) | Implemented; not yet run in a container against the live stream |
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
# or as a container (reads AIS_API_KEY, AIS_BOUNDING_BOXES, AIS_MESSAGE_TYPES from .env):
docker compose --profile apps up -d producer
```

The container uses the same `uv` base image as the consumer. It is the way the producer runs on the Azure VM (see `infra/doc.md`).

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

Reference data pulled on demand (scheduled by the Airflow DAGs `ingest_ports` (weekly) and `ingest_weather` (every 6 h); see `airflow/doc.md`) into bronze Delta tables on MinIO. Run manually for now:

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
- Scheduled by Airflow (see `airflow/doc.md`), which runs them in-process in its own image; there is still no separate Dockerfile for the loaders.
- Not loaded yet: MID-to-country and AIS ship-type seeds, OpenSanctions, EEZ polygons, NDBC/CO-OPS observations.

## Dependencies

`websockets`, `confluent-kafka`, `python-dotenv`, `deltalake`, `arro3-core`, `httpx`; `pytest` as a dev dependency (declared in the root `pyproject.toml`).
