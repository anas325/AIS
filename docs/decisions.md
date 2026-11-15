# Design decisions

## Streaming serving layer: foreachBatch + JDBC staging + SQL upsert

- **Why Postgres for serving:** Grafana queries it directly; `vessel_latest` needs keyed upserts, which Delta on MinIO serves poorly at 10 s latency.
- **Why foreachBatch with staging tables:** Spark's JDBC writer only appends. Bulk-loading a batch into an unlogged staging table and upserting with `INSERT ... ON CONFLICT` keeps writes idempotent, so a replayed batch after a crash is harmless (only `stream_metrics` can duplicate a row).
- **Why reuse `silver_transforms`:** streaming and silver apply identical validation, so the dashboard and the lake never disagree on what a valid position is.
- **Why a broadcast latitude-band + haversine geofence:** the port table is a few thousand rows, so no spatial index is needed. Trade-off: it is coarse (radius around a port point, not a polygon); the dbt port geofence seeds can replace it later.
- **Why `serving.sql` is run by the job:** `init.sql` only runs on a fresh Postgres volume; running the idempotent script at job start lets existing volumes pick up new tables.
- **Why SQL goes through the JVM JDBC driver:** the Spark image has no Python Postgres client, and `--packages` already ships the driver.
