"""Weekly: reload the World Port Index and UN/LOCODE into bronze, then refresh the silver
`ports` and `locodes` tables. Reference data changes rarely, and each run appends a full
snapshot (116k LOCODE rows), so this is deliberately not daily."""
from __future__ import annotations

import pendulum
from airflow import DAG
from ais_jobs import DEFAULT_ARGS, loader_task, silver_task

with DAG(
    dag_id="ingest_ports",
    description="WPI + UN/LOCODE -> bronze -> silver ports/locodes",
    schedule="0 3 * * 0",  # Sundays 03:00 UTC
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ais", "reference", "bronze", "silver"],
    doc_md=__doc__,
) as dag:
    wpi = loader_task("load_wpi", "ports.py", "wpi")
    locode = loader_task("load_locode", "ports.py", "locode")
    silver = silver_task("bronze_to_silver_ports", only="ports,locodes")

    # Single-writer caveat (no DynamoDB lock): the loaders write different tables, but run
    # them one after the other to keep memory and API pressure low.
    wpi >> locode >> silver
