"""Shared task factories for the AIS DAGs.

Spark (silver) and dbt (gold) run as sibling containers started through the Docker socket, using
the same images and settings as the `bronze-to-silver` and `dbt` services in docker-compose.yml.
Bind mounts need *host* paths, so HOST_PROJECT_DIR must point at the repo checkout on the host.
"""
from __future__ import annotations

import os
from datetime import timedelta

from airflow.operators.bash import BashOperator
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

# Compose names networks and volumes <project>_<name>; the project is `name:` in docker-compose.yml.
COMPOSE_PROJECT = "ais-maritime-pipeline"
NETWORK = f"{COMPOSE_PROJECT}_default"
DOCKER_URL = "unix://var/run/docker.sock"

SPARK_IMAGE = "apache/spark:3.5.3"
DBT_IMAGE = "ais-dbt:1.9.4"  # built by `docker compose --profile jobs build dbt`
SPARK_POOL = "spark"  # 1 slot: the worker has 4 cores and the streaming job holds one

DEFAULT_ARGS = {
    "owner": "ais",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

INGESTION_DIR = "/opt/airflow/ingestion"


def _host_dir(sub: str) -> str:
    root = os.environ.get("HOST_PROJECT_DIR")
    if not root:
        raise RuntimeError("HOST_PROJECT_DIR is not set (see .env.example)")
    return f"{root.rstrip('/')}/{sub}"


def _s3_env() -> dict[str, str]:
    return {
        "MINIO_ROOT_USER": os.environ["MINIO_ROOT_USER"],
        "MINIO_ROOT_PASSWORD": os.environ["MINIO_ROOT_PASSWORD"],
    }


def loader_task(task_id: str, script: str, *args: str) -> BashOperator:
    """Run an ingestion/batch loader inside the Airflow image (S3_ENDPOINT and MinIO
    credentials come from the scheduler's environment)."""
    return BashOperator(
        task_id=task_id,
        bash_command=f"python {INGESTION_DIR}/batch/{script} {' '.join(args)}",
        execution_timeout=timedelta(minutes=30),
    )


def silver_task(task_id: str, only: str | None = None, full_refresh: bool = False) -> DockerOperator:
    """bronze_to_silver on the Spark cluster. The driver runs in this container."""
    job_args = []
    if only:
        job_args += ["--only", only]
    if full_refresh:
        job_args.append("--full-refresh")
    script = (
        "exec /opt/spark/bin/spark-submit "
        "--master spark://spark-master:7077 "
        "--packages io.delta:delta-spark_2.12:3.2.1,org.apache.hadoop:hadoop-aws:3.3.4 "
        "--conf spark.jars.ivy=/ivy "
        "--conf spark.driver.host=$(hostname -i) "
        "--conf spark.driver.bindAddress=0.0.0.0 "
        "--conf spark.driver.port=7001 --conf spark.blockManager.port=7002 "
        "--conf spark.executor.memory=1g --conf spark.cores.max=2 "
        '/opt/jobs/batch/spark_jobs/bronze_to_silver.py "$@"'
    )
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        docker_url=DOCKER_URL,
        network_mode=NETWORK,
        entrypoint=["/bin/sh", "-c", script, "--", *job_args],
        command=[],
        environment={"S3_ENDPOINT": "http://minio:9000", **_s3_env()},
        mounts=[
            Mount(source=_host_dir("batch"), target="/opt/jobs/batch", type="bind", read_only=True),
            Mount(source=f"{COMPOSE_PROJECT}_spark-ivy", target="/ivy", type="volume"),
        ],
        # As the bronze-to-silver compose service: the image user (spark, uid 185) cannot write a
        # fresh root-owned volume, and ivy then fails with FileNotFoundException on /ivy/cache.
        user="root",
        auto_remove="success",
        mount_tmp_dir=False,
        pool=SPARK_POOL,
        execution_timeout=timedelta(hours=1),
    )


def dbt_task(task_id: str, *dbt_args: str) -> DockerOperator:
    """dbt (dbt-duckdb) silver -> gold, plus the Postgres analytics copy."""
    return DockerOperator(
        task_id=task_id,
        image=DBT_IMAGE,
        docker_url=DOCKER_URL,
        network_mode=NETWORK,
        command=list(dbt_args),
        environment={
            "S3_ENDPOINT_HOST": "minio:9000",
            "POSTGRES_USER": os.environ["POSTGRES_USER"],
            "POSTGRES_PASSWORD": os.environ["POSTGRES_PASSWORD"],
            **_s3_env(),
        },
        mounts=[
            Mount(source=_host_dir("dbt"), target="/dbt", type="bind", read_only=True),
            Mount(source=f"{COMPOSE_PROJECT}_dbt-state", target="/dbt_state", type="volume"),
        ],
        auto_remove="success",
        mount_tmp_dir=False,
        execution_timeout=timedelta(minutes=30),
    )
