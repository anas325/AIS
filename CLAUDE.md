# AIS Maritime Pipeline

End-to-end data engineering project: live vessel positions from aisstream.io flow through Kafka into a medallion lakehouse (bronze/silver/gold) and a Postgres serving DB, visualised in Grafana/Superset/Power BI.

## Architecture

```
aisstream.io (wss) -> producer -> Kafka [ais.raw, ais.dlq]
                                    |-> consumer      -> bronze (Delta/Parquet on MinIO)
                                    |-> Spark stream  -> clean + geofence -> Postgres (serving)
weather / ports APIs -> ingestion/batch -> bronze
bronze -> Spark batch (bronze_to_silver) -> silver -> dbt (staging/intermediate/marts) -> gold
Airflow orchestrates reference-data ingestion and silver_to_gold.
Prometheus + Grafana monitor Kafka and the serving DB.
```

## Repository layout

- `ingestion/producer/` – websocket -> Kafka (`main.py`, `Dockerfile`; compose service `producer` in profile `apps`; `schemas.py` planned)
- `ingestion/consumer/` – Kafka -> bronze
- `ingestion/batch/` – weather and port reference data -> bronze
- `streaming/spark_stream/` – `job.py` (I/O wiring) + `transformations.py` (pure functions, unit-tested)
- `batch/spark_jobs/` – bronze -> silver (`silver_transforms.py` pure functions, `bronze_to_silver.py` job; implemented, see `batch/doc.md` for verification status)
- `dbt/` – dbt-duckdb project: staging / intermediate / marts, seeds hold port geofence radii; implemented, gold is Parquet in `s3://gold`
- `airflow/` – DAGs (`ingest_ports`, `ingest_weather`, `silver_to_gold`), `plugins/ais_jobs.py` task factories, custom image; implemented, see `airflow/doc.md`
- `infra/` – Kafka topic configs, Postgres `init.sql`, Prometheus, Grafana (dashboard JSON committed), Caddy, `azure/` (Bicep + cloud-init for the single Spot VM; override in `docker-compose.azure.yml`)
- `notebooks/` – PySpark exploration notebooks (`00_exploration.ipynb` checks bronze); run in the Jupyter container
- `tests/unit`, `tests/integration`
- `docs/decisions.md` – record why Kafka, why Delta, trade-offs when making design choices

Not everything above exists yet; the target tree is the plan. Implemented so far: producer, consumer, batch loaders, bronze-to-silver job, notebooks and `infra/` basics.

## Module documentation

Every top-level module (`ingestion/`, `streaming/`, `batch/`, `dbt/`, `airflow/`, `infra/`, `notebooks/`) has a `doc.md` at its root describing what it does, its components and their status, configuration, how to run it, and known gaps. **Update the module's `doc.md` in the same change whenever you add, remove or alter behaviour, config, interfaces or status in that module.** When creating a new module, create its `doc.md` first. Existing: `ingestion/doc.md`, `batch/doc.md`, `streaming/doc.md`, `infra/doc.md`, `notebooks/doc.md`, `dbt/doc.md`, `airflow/doc.md`.

## Commands

- Python env: `uv sync`; run with `uv run ...` (Python >= 3.14, `package = false`, so it is an app, not a library)
- Run producer locally: `uv run python ingestion/producer/main.py`
- Run consumer locally: `uv run python ingestion/consumer/main.py` (or `docker compose --profile apps up -d consumer`)
- Run batch loaders: `uv run python ingestion/batch/ports.py` then `uv run python ingestion/batch/weather.py`
- Notebooks: `docker compose --profile notebooks up -d jupyter`, then http://localhost:8888 (token `JUPYTER_TOKEN`, default `ais-dev`). Commit notebooks without outputs.
- Silver job: `docker compose --profile jobs run --rm bronze-to-silver [--only ais,ports,locodes,weather] [--full-refresh]` (runs on the Spark cluster; do not run while a cluster-mode notebook is open)
- Airflow DAGs (paused until unpaused): UI http://localhost:8085; `docker compose up -d airflow-webserver airflow-scheduler`; needs `HOST_PROJECT_DIR` in `.env` (see `airflow/doc.md`)
- dbt silver -> gold (dbt-duckdb, reads silver Delta, writes Parquet to `s3://gold`): `docker compose --profile jobs run --rm dbt build` (see `dbt/doc.md`; run the silver job first)
- Streaming job (Kafka -> Postgres serving, feeds the Grafana "AIS Live Maritime" dashboard): `docker compose --profile streaming up -d spark-stream` (see `streaming/doc.md`)
- Azure (single Spot VM): deploy `infra/azure/main.bicep`, then on the VM `infra/azure/stack.sh up|ps|logs` (see `infra/doc.md`)
- Unit tests: `uv run pytest tests/unit` (Spark tests skip on the host; run them with `docker compose --profile notebooks run --rm --no-deps jupyter python3 -m pytest /workspace/tests/unit/test_silver_transforms.py -q`)
- Stack: `cp .env.example .env`, fill in secrets, then `docker compose up -d`
- Planned Makefile targets: `make up / down / test / lint`; lint with ruff, test with pytest

## Local service endpoints

| Service | URL / port |
| --- | --- |
| Kafka (host) | `localhost:9092`; inside compose use `kafka:29092` |
| Kafka UI | http://localhost:8090 |
| MinIO console | http://localhost:9001 (buckets: `bronze`, `silver`, `gold`) |
| Postgres | `localhost:5432`, DBs `ais` (serving) and `airflow` |
| pgAdmin | http://localhost:5050 (server "AIS Postgres" pre-registered; enter `POSTGRES_PASSWORD` on first connect) |
| Jupyter (opt-in `notebooks` profile) | http://localhost:8888 |
| Spark master UI | http://localhost:8080 |
| Airflow | http://localhost:8085 |
| Prometheus / Grafana | http://localhost:9090 / http://localhost:3000 |

## Conventions

- **Secrets:** never commit `.env`. Add new variables to `.env.example`. The producer reads `AIS_API_KEY` from `ingestion/.env` or the environment.
- **Kafka:** topic `ais.raw` is keyed by MMSI so each vessel stays ordered within a partition. Unparseable/invalid records go to `ais.dlq`. Auto topic creation is off; topics are created by `kafka-init` in compose.
- **Bronze is raw and immutable** – store messages as received; all cleaning happens in silver and later.
- **Keep Spark logic in pure functions** (`transformations.py`, `silver_transforms.py`) so it is testable without a cluster. Spark job code must be **Python 3.8 compatible** (the Spark image's Python) and use no Python UDFs.
- **Silver never silently drops AIS rows:** rejects go to `silver/ais_quarantine` with a reason. Note `from_json` returns a struct of nulls, not null, for malformed JSON; test `MessageType IS NULL`.
- **Tests:** unit tests for parsers/transformations; integration tests exercise producer -> Kafka -> consumer.
- **dbt:** model naming `stg_*`, `int_*`, `fct_*`, `dim_*`.
- Pin image and dependency versions (exception: MinIO uses Chainguard `:latest` because MinIO no longer publishes images to Docker Hub/quay.io); this project is a portfolio piece, so keep README, diagrams and decisions doc current.
