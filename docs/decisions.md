# Design decisions

## Hosting: one Azure Spot VM running docker compose

- **Why one VM:** the stack is ~15 containers built for compose. Managed equivalents (Event Hubs Kafka surface, Postgres Flexible Server, Synapse/Databricks/HDInsight for Spark, managed Airflow) would cost 150-400+ USD/month before any data flows and need code changes; a 16 GB VM runs the same compose file for ~20-35 USD/month.
- **Why Spot:** 70-90% cheaper than pay-as-you-go. The pipeline tolerates outages: Kafka, Postgres and the stream checkpoint survive a deallocation, and a Logic App starts the VM again after an eviction. The cost is a gap in live data during an eviction.
- **Why keep MinIO instead of Blob Storage:** S3 paths, Delta, dbt-duckdb and the Spark S3A config stay identical to local; Blob would need `abfss://` and different auth in three places. Trade-off: the lake lives on the VM disk with no redundancy.
- **Why only Grafana is public:** it is the portfolio-facing view. Everything else binds to localhost and is reached through SSH tunnels, so the NSG only opens 80/443 (Caddy, automatic HTTPS) and 22 from one IP.
- **Why Grafana reads Postgres as a separate read-only role:** anonymous viewers of a Grafana dashboard can send arbitrary SQL to its data sources (`/api/ds/query`), not just run the saved panels. With the pipeline user (a superuser in the postgres image) that meant anyone could change data or run shell commands via `COPY ... TO PROGRAM`. Grafana now uses `grafana_reader` with `SELECT` on `serving` and `analytics` only; the public side also has no login page (admins use the SSH tunnel).
- **Why secrets are copied by hand, not passed to the deployment:** custom data and deployment parameters are stored in Azure; an `scp`'d `.env` is not. Key Vault would be the next step.

## Orchestration: three Airflow DAGs, sibling containers via the Docker socket

- **Why three DAGs:** ports/LOCODE are weekly (each run appends a full 116k-row snapshot), weather is every 6 h, and silver -> gold is hourly. One daily DAG would either bloat bronze or under-refresh gold.
- **Why DockerOperator for Spark and dbt:** it reuses the exact images and flags of the compose services, so a DAG run and a manual `docker compose run` behave the same, and Airflow's image needs neither Java nor dbt. Loaders are plain Python and run in-process.
- **Trade-off:** the scheduler mounts the Docker socket (root-equivalent on the host) and bind mounts need the host path (`HOST_PROJECT_DIR`). Fine for local dev; a socket proxy or a remote executor would replace it elsewhere.
- **Why a 1-slot `spark` pool:** the worker has 4 cores, streaming holds 1 and each silver run takes 2, so two concurrent silver runs would block on resources.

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
