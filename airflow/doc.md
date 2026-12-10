# Airflow

Orchestrates reference-data ingestion and the bronze -> silver -> gold refresh. Airflow 2.10.4, `LocalExecutor`, metadata in the Postgres `airflow` database. UI: http://localhost:8085 (`AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`).

## Status

| Component | Path | State |
| --- | --- | --- |
| Custom image (docker provider + loader deps) | `Dockerfile` (image `ais-airflow:2.10.4`) | Implemented |
| Task factories | `plugins/ais_jobs.py` | Implemented |
| DAG `ingest_ports` | `dags/ingest_ports.py` | Implemented; **DAG imports, tasks not run live** |
| DAG `ingest_weather` | `dags/ingest_weather.py` | Implemented; `load_weather` task **verified live** |
| DAG `silver_to_gold` | `dags/silver_to_gold.py` | Implemented; **verified live end to end** (`airflow dags test`: Spark silver job, then dbt build 64/64) |
| Compose wiring | `docker-compose.yml` (`airflow-*`) | Implemented |

All DAGs are created **paused** (Airflow default). Unpause them in the UI or with `docker compose exec airflow-scheduler airflow dags unpause <dag_id>`. Verified 2026-11-15 using `airflow dags test` / `tasks test`, which run tasks without the scheduler; the scheduled path itself has not been observed.

## DAGs

| DAG | Schedule | Tasks |
| --- | --- | --- |
| `ingest_ports` | weekly, Sun 03:00 UTC | `load_wpi` >> `load_locode` >> `bronze_to_silver_ports` (`--only ports,locodes`) |
| `ingest_weather` | every 6 h | `load_weather` (Open-Meteo marine forecast -> `bronze/weather_marine`) |
| `silver_to_gold` | hourly | `bronze_to_silver` (`--only ais,weather`, incremental) >> `dbt_build` (`dbt build`: seed, models, tests, Postgres `analytics` copy) |

Why this split: WPI and LOCODE change rarely and each run appends a full snapshot (116k LOCODE rows), so they are weekly; forecasts refresh several times a day; AIS and gold are hourly. `catchup=False` and `max_active_runs=1` everywhere. Retries: 1, after 5 minutes.

Dependencies between DAGs are by convention, not enforced: `ingest_weather` needs `bronze/ports_wpi` (run `ingest_ports` first), and new weather snapshots reach silver on the next `silver_to_gold` run.

## How tasks execute

- **Loaders** (`ingestion/batch/*.py`) run in-process via `BashOperator` in the scheduler container. `./ingestion` is mounted at `/opt/airflow/ingestion`; their dependencies are in `Dockerfile`.
- **Spark silver job and dbt** run as **sibling containers** started through the Docker socket (`DockerOperator`), using the same images and flags as the `bronze-to-silver` and `dbt` compose services. They join the compose network, and the Spark driver runs in the task container.
- **Pool `spark` (1 slot)**, created by `airflow-init`, serialises Spark jobs: the worker has 4 cores, the streaming job holds 1 and each silver run takes 2.

## Configuration

- `HOST_PROJECT_DIR` in `.env` (required; compose refuses to start the scheduler without it): the repo's absolute path **on the Docker host**, e.g. `C:/_Projects/AIS`. Sibling containers bind-mount `batch/` and `dbt/` from there, which is why it cannot be a container path.
- `DOCKER_GID` in `.env` (default `0`): the host group that owns `/var/run/docker.sock`, added to the scheduler with `group_add`. Required on a Linux host (e.g. the Azure VM), where the socket is `root:docker 660` and the `airflow` user (uid 50000) otherwise fails with `Error while fetching server API version: ('Connection aborted.', PermissionError(13, 'Permission denied'))`. Set it to `getent group docker | cut -d: -f3`. Docker Desktop does not need it.
- The scheduler gets `S3_ENDPOINT`, the MinIO credentials and the Postgres credentials from compose.
- The Spark silver task runs as `root` and caches `--packages` jars in the `spark-ivy` volume, like the `bronze-to-silver` compose service. As the image's `spark` user it cannot write a fresh, root-owned volume and fails with `FileNotFoundException: /ivy/cache/resolved-...xml`. The first run on a new host downloads about 280 MB.
- `plugins/ais_jobs.py` hardcodes the compose project name (`ais-maritime-pipeline`, used for the network and the `spark-ivy` and `dbt-state` volumes) and the dbt image tag `ais-dbt:1.9.4`.

## Running

```bash
docker compose up -d airflow-webserver airflow-scheduler    # builds ais-airflow on first use
docker compose --profile jobs build dbt                     # the DAG runs the ais-dbt:1.9.4 image
docker compose exec airflow-scheduler airflow dags test silver_to_gold
docker compose exec airflow-scheduler airflow tasks test ingest_weather load_weather 2026-11-15
```

Prerequisites for `silver_to_gold`: bronze has AIS data (consumer running) and the Spark cluster is up. Do not run it while a cluster-mode notebook is open (shared driver ports 7001/7002).

## Known gaps

- **Docker socket mounted into the scheduler** is root-equivalent on the host. Acceptable for a local dev stack, not for production (use a socket proxy or a Kubernetes/ECS executor there).
- **`airflow dags test` does not apply pool slots**, so pool serialisation is not exercised by the tests above. Concurrent runs of `ingest_ports` and `silver_to_gold` should queue on the pool when scheduled normally; unverified.
- No alerting (email/Slack) on failure, and no SLAs. Task failures are visible in the UI only.
- Task logs live in the scheduler container (no log volume), so they are lost when it is recreated.
- A failing dbt data test fails the DAG run, but gold Parquet and Postgres are already overwritten by then (see `dbt/doc.md`).
- No `dbt docs` or source-freshness task.
- The DAGs rely on host-path bind mounts, so they will not work as-is if Docker runs on a different host than the one holding the repo.
