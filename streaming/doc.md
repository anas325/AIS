# Streaming (Spark Structured Streaming)

Kafka `ais.raw` -> clean + port geofence -> Postgres `serving` schema, which Grafana reads.

## Status

| Component | Path | State |
| --- | --- | --- |
| Pure transformations | `spark_stream/transformations.py` | Implemented; 6 Spark unit tests pass (`tests/unit/test_stream_transformations.py`) |
| Stream job (I/O wiring) | `spark_stream/job.py` | Implemented; verified live (first batch: 50k messages -> 17k vessels in ~84 s on 1 core) |
| Compose service | `docker-compose.yml`, `spark-stream`, profile `streaming` | Implemented |
| Serving schema | `infra/postgres/serving.sql` | Implemented |
| Dashboard | `infra/grafana/dashboards/ais-live.json` | Implemented; all panel queries verified through the Grafana API |

## How it works

Per micro-batch (`foreachBatch`, trigger 10 s):

1. Kafka rows are reshaped to the bronze layout and parsed with `batch/spark_jobs/silver_transforms.py`, so streaming and silver share the same cleaning and validation rules.
2. The newest position per MMSI is tagged with the nearest silver `ports` entry within `GEOFENCE_RADIUS_KM` (`in_port`). If silver `ports` does not exist yet, geofencing is skipped.
3. The batch is bulk-loaded to `serving.stg_*` over JDBC, then upserted with SQL (an older event never overwrites a newer one). The job runs SQL through the JVM's JDBC driver, so no Python Postgres client is needed.
4. One row per batch goes to `serving.stream_metrics`: input, valid, rejected and skipped counts, vessels, end-to-end lag, duration.

Serving tables: `vessel_latest` (1 row per vessel), `position_history` (rolling `HISTORY_RETENTION_HOURS`), `stream_metrics` (7 days).

Counts: `rejected_rows` = position reports failing validation (invalid MMSI/position/time). `skipped_rows` = other message types and unparseable JSON. Bronze keeps everything raw.

## Data retention (serving DB)

The serving DB is disposable: it can be rebuilt by replaying Kafka or silver, and it is not backed up. Cleanup runs after every non-empty batch, so it also runs on batches with no valid positions.

| Table | Kept for | Setting |
| --- | --- | --- |
| `vessel_latest` | 7 days since the vessel's last position (one row per MMSI) | `VESSEL_LATEST_RETENTION_DAYS` |
| `position_history` | 24 hours, rolling | `HISTORY_RETENTION_HOURS` |
| `stream_metrics` | 7 days | `METRICS_RETENTION_DAYS` |
| `stg_*` staging | one batch (truncated each batch) | none |

Cleanup pauses if the stream receives no messages at all. Other layers: Kafka `ais.raw` 24 h and `ais.dlq` 7 days (set in `kafka-init`); bronze and silver on MinIO have no expiry.

## Configuration

Env vars (see the `job.py` docstring for all): `STREAM_STARTING_OFFSETS` (default `latest`; only applies to an empty checkpoint), `STREAM_CHECKPOINT` (default `s3a://silver/_checkpoints/serving_stream`), `STREAM_MAX_OFFSETS_PER_TRIGGER`, `STREAM_TRIGGER_SECONDS`, `GEOFENCE_RADIUS_KM` (5), plus the retention settings above.

## Run

```bash
docker compose --profile streaming up -d spark-stream
docker compose logs -f spark-stream
```

Driver UI: http://localhost:4041. To replay from the start of the topic, use a new checkpoint path with `STREAM_STARTING_OFFSETS=earliest`. Spark job code must stay Python 3.8 compatible and UDF-free.

Tests (run in the Jupyter container): `docker compose --profile notebooks run --rm --no-deps jupyter python3 -m pytest /workspace/tests/unit/test_stream_transformations.py -q`

## Known gaps

- At-least-once: replaying a batch is idempotent for the serving tables, but can duplicate a `stream_metrics` row.
- A checkpoint that commits an empty batch 0 (starting at `latest` with no traffic) then waits for new data; use a new checkpoint path to start from `earliest`.
- With a 5 km radius about half of vessels count as `in_port` (many WPI harbours and anchorages); tune `GEOFENCE_RADIUS_KM` or switch to the dbt port geofence seeds when they exist.
- Rejects are counted but not published to `ais.dlq`.
- The worker was raised to 4 cores / 4g; the stream uses 1 core, `bronze-to-silver` 2.
