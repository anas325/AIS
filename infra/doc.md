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

## Known gaps

- `init.sql` only runs on a fresh `postgres-data` volume; schema changes need a migration or `docker compose down -v`.
- Serving-layer tables are not defined yet.
- The Postgres username in `servers.json` is hardcoded to `ais`.
