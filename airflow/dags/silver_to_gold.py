"""Hourly: bronze -> silver (AIS + weather, incremental) -> gold (dbt build, which also refreshes
the Postgres `analytics` copy). The Spark job is incremental and idempotent, and dbt rebuilds gold
in full, so a retry or an overlapping backfill is safe. `build` runs the dbt tests, so a failing
data test fails the DAG run (gold Parquet and Postgres are already written by then; see dbt/doc.md)."""
from __future__ import annotations

import pendulum
from airflow import DAG
from ais_jobs import DEFAULT_ARGS, dbt_task, silver_task

with DAG(
    dag_id="silver_to_gold",
    description="bronze_to_silver (ais, weather) >> dbt build",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ais", "silver", "gold", "dbt"],
    doc_md=__doc__,
) as dag:
    silver = silver_task("bronze_to_silver", only="ais,weather")
    gold = dbt_task("dbt_build", "build")

    silver >> gold
