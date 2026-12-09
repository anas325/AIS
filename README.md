# AIS Maritime Pipeline

An end-to-end data engineering project. Live vessel positions from [aisstream.io](https://aisstream.io) flow through Kafka into a medallion lakehouse (bronze / silver / gold on MinIO) and a Postgres serving database, and are visualised in Grafana, Superset and Power BI.

- **Speed path:** Kafka -> Spark Structured Streaming -> Postgres -> Grafana "AIS Live Maritime" dashboard, with seconds of latency.
- **Batch path:** Kafka -> consumer -> bronze (Delta) -> Spark job -> silver (Delta) -> dbt -> gold (Parquet) -> Postgres `analytics` for BI tools.
- **Reference data:** port and weather APIs are loaded into bronze on a schedule by Airflow.
- **Monitoring:** Prometheus and Grafana track Kafka lag and the serving DB.

The design is a Lambda-style hybrid (a hot streaming path plus a batch path) over a medallion lakehouse. The streaming job reuses the silver validation logic, so both paths agree on what a valid position is. See [docs/decisions.md](docs/decisions.md) for the trade-offs.

![Architecture](docs/architecture-overview.png)

## Quick start

```bash
cp .env.example .env        # fill in secrets (AIS_API_KEY etc.)
docker compose up -d        # core stack: Kafka, MinIO, Postgres, Spark, Prometheus, Grafana
uv sync                     # Python >= 3.14
uv run python ingestion/producer/main.py
```

Optional pieces run from compose profiles: `apps` (consumer), `streaming` (Spark stream), `jobs` (silver job and dbt) and `notebooks` (Jupyter). The exact commands and local ports are in [CLAUDE.md](CLAUDE.md).

## Deploy to Azure

The full stack runs on a single Azure Spot VM (about 20-35 USD/month): Bicep in `infra/azure/`, a compose override that keeps admin UIs private, and Caddy serving Grafana over HTTPS. Runbook in [infra/doc.md](infra/doc.md#azure-deployment-single-spot-vm); rationale in [docs/decisions.md](docs/decisions.md).

## Repository layout

| Path | Purpose |
| --- | --- |
| `ingestion/` | websocket producer, Kafka consumer, batch loaders for ports and weather |
| `streaming/` | Spark Structured Streaming job (Kafka -> Postgres serving) |
| `batch/` | Spark bronze -> silver job |
| `dbt/` | dbt-duckdb project, silver -> gold marts |
| `airflow/` | DAGs: `ingest_ports`, `ingest_weather`, `silver_to_gold` |
| `infra/` | Kafka topics, Postgres init SQL, Prometheus, Grafana dashboards, Caddy, Azure deployment (Bicep, cloud-init) |
| `notebooks/` | PySpark exploration notebooks |
| `docs/` | design decisions and architecture diagrams |

Each top-level module has a `doc.md` with its components, configuration, status and known gaps.

## Tests

```bash
uv run pytest tests/unit
```

Spark-based tests skip on the host; see [CLAUDE.md](CLAUDE.md) for running them in the Jupyter container.
