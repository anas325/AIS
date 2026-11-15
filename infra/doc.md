# Infra

Configuration for the supporting services defined in the root `docker-compose.yml`.

## Components

| Path | Purpose | State |
| --- | --- | --- |
| `kafka/` | Topic configs (`ais.raw`, `ais.dlq`) | Topics are currently created inline by the `kafka-init` service in compose; this folder is not used yet |
| `postgres/init.sql` | Runs once on first start: creates the `airflow` database and the `serving` and `analytics` schemas in `ais` | Implemented |
| `pgadmin/servers.json` | Pre-registers the "AIS Postgres" server in pgAdmin (host `postgres`, db `ais`, user `ais`) | Implemented |
| `prometheus/prometheus.yml` | Scrapes Prometheus itself and `kafka-exporter:9308` | Implemented, minimal |
| `grafana/provisioning/` | Data sources (Prometheus, Postgres serving DB, Postgres gold DB) and dashboard provider | Implemented |
| `postgres/serving.sql` | Serving tables for the streaming job (`vessel_latest`, `position_history`, `stream_metrics`, staging); idempotent, also run by the job on start | Implemented |
| `grafana/dashboards/` | Dashboard JSON committed to git | `ais-live.json` ("AIS Live Maritime": map, KPIs, throughput, lag, ports, Kafka); datasource UIDs `serving-db` and `prometheus` are pinned in provisioning. `ais-gold.json` ("AIS Maritime Analytics (Gold)"): batch dashboard over the dbt gold marts in Postgres `analytics` via datasource `gold-db`. It has 6 KPIs, a position-density map, fleet mix, navigational status, busiest ports, arrivals/departures, traffic vs wave height, dwell by category, a port scorecard and tables of longest calls and most active vessels, with Port and Ship category filters. It is a snapshot of the last dbt run, not time-filtered, and its panel SQL was checked against live data (rendering not checked visually). Panels needing completed port calls (dwell by category, average dwell) are empty until vessels have left a geofence. |

## Postgres client (pgAdmin)

Web UI at http://localhost:5050, run in single-user mode (no login screen). The "AIS Postgres" server is pre-registered; enter the value of `POSTGRES_PASSWORD` on first connect. If you change `POSTGRES_USER` in `.env`, update `Username` in `pgadmin/servers.json`.

Variables: `PGADMIN_DEFAULT_EMAIL`, `PGADMIN_DEFAULT_PASSWORD`, `PGADMIN_PORT` (see `.env.example`).

## Jupyter (notebooks)

`jupyter/Dockerfile` builds the opt-in `jupyter` service (profile `notebooks`): `apache/spark:3.5.3` + PySpark 3.5.3 + Delta 3.2.1 + JupyterLab, acting as the driver for the compose Spark cluster (`spark://spark-master:7077`, fixed in the notebook; there is no local-mode option) and reading MinIO over S3A. See `notebooks/doc.md`. Variables: `JUPYTER_PORT`, `JUPYTER_TOKEN`. The `.ivy2` directory is created in the image so the `jupyter-ivy` volume inherits `spark` ownership (without it Spark cannot cache packages).

## Spark job service (`bronze-to-silver`)

Opt-in one-shot service in `docker-compose.yml` (profile `jobs`) using `apache/spark:3.5.3`: it runs `spark-submit` in client mode against `spark://spark-master:7077` with `--packages` for Delta and hadoop-aws, mounts `./batch` read-only and shares the `jupyter-ivy` volume as the Ivy cache (`/ivy`). Driver ports are fixed (7001/7002), so it cannot run alongside a cluster-mode notebook. See `batch/doc.md`.

## Known gaps

- `init.sql` only runs on a fresh `postgres-data` volume; schema changes need a migration or `docker compose down -v`.
- The Spark worker is sized 4 cores / 4g for the streaming job plus batch job; the Docker VM needs the memory.
- The Postgres username in `servers.json` is hardcoded to `ais`.
