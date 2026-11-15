# Design decisions

## Silver to gold: dbt-duckdb over silver Delta, gold as Parquet

- **Why dbt-duckdb:** DuckDB reads silver Delta on MinIO in place (`delta_scan`) and writes marts straight to `s3://gold`. One pip package in a short-lived container, no Thrift server or metastore, and no spare worker cores needed (the Spark worker is already committed to streaming and the silver job).
- **Alternatives rejected:** dbt-spark needs a Thrift server plus a metastore and competes for cores; dbt-postgres would force copying silver into Postgres and leave the `gold` bucket unused.
- **Trade-off:** gold is Parquet, not Delta, because dbt-duckdb cannot write Delta. Each run rewrites every mart, with no ACID table swap. Acceptable at this volume.
- **Why the geofence is rebuilt in dbt:** the streaming job's haversine geofence feeds the live dashboard; gold recomputes it with the same idea (nearest port within a radius) but with radius per harbor size from a seed, so history can be re-derived when radii change.
- **Why also copy gold to Postgres:** BI tools query Postgres easily; the lake stays the source of truth. Trade-off: a second full copy per run, and a non-atomic two-step write (DuckDB cannot span two attached databases in one transaction).
- **Why no dbt_utils:** built-in tests plus singular SQL tests cover the grains, so there are no packages to install or pin.

## Streaming serving layer: foreachBatch + JDBC staging + SQL upsert

- **Why Postgres for serving:** Grafana queries it directly; `vessel_latest` needs keyed upserts, which Delta on MinIO serves poorly at 10 s latency.
- **Why foreachBatch with staging tables:** Spark's JDBC writer only appends. Bulk-loading a batch into an unlogged staging table and upserting with `INSERT ... ON CONFLICT` keeps writes idempotent, so a replayed batch after a crash is harmless (only `stream_metrics` can duplicate a row).
- **Why reuse `silver_transforms`:** streaming and silver apply identical validation, so the dashboard and the lake never disagree on what a valid position is.
- **Why a broadcast latitude-band + haversine geofence:** the port table is a few thousand rows, so no spatial index is needed. Trade-off: it is coarse (radius around a port point, not a polygon); the dbt port geofence seeds can replace it later.
- **Why `serving.sql` is run by the job:** `init.sql` only runs on a fresh Postgres volume; running the idempotent script at job start lets existing volumes pick up new tables.
- **Why SQL goes through the JVM JDBC driver:** the Spark image has no Python Postgres client, and `--packages` already ships the driver.
