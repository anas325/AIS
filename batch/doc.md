# Batch (Spark jobs)

Spark batch jobs that transform lake layers. Not to be confused with `ingestion/batch/`, which pulls reference data from APIs into bronze.

## Status

| Component | Path | State |
| --- | --- | --- |
| Silver transformations (pure DataFrame functions) | `spark_jobs/silver_transforms.py` | Implemented; 13 Spark unit tests pass |
| Bronze -> silver job | `spark_jobs/bronze_to_silver.py` | Implemented; **only partly verified live** (see below) |
| Compose job service | `docker-compose.yml`, service `bronze-to-silver`, profile `jobs` | Implemented |
| Silver -> gold | `../dbt/` | dbt models implemented (see `dbt/doc.md`); Airflow `silver_to_gold` DAG implemented (`airflow/doc.md`) |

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

The driver runs in the job container and executes on the compose cluster (`spark-master` + `spark-worker`). The cluster images have no Delta or S3 jars, so `--packages` ships `delta-spark` and `hadoop-aws` from the driver (cached in the shared `jupyter-ivy` volume; the first run downloads about 280 MB). S3 credentials come from `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`. Each run also leaves those jars and its executor logs in the worker's `/opt/spark/work/app-*` (inside the container, not a volume); the worker deletes finished applications' folders after a day (`SPARK_WORKER_OPTS` in `docker-compose.yml`), after they had reached 20 GB on the VM.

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
- Scheduled by the Airflow DAGs `silver_to_gold` (`--only ais,weather`, hourly) and `ingest_ports` (`--only ports,locodes`, weekly); see `airflow/doc.md`.
- Silver is append-only per message. There is no vessel dimension (latest non-null static attributes per MMSI) yet; that is now `dim_vessel` in dbt.
- `ExtendedClassBPositionReport` also carries a name, ship type and dimensions; only the position is used.
- AIS volume is small now; for large volumes consider `OPTIMIZE`/compaction, since each run adds small files.
