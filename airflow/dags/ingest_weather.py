"""Every 6 hours: pull a fresh Open-Meteo marine forecast per port into bronze.
Each run appends a snapshot, so forecast history builds up. Needs bronze/ports_wpi to exist
(run `ingest_ports` first). Silver picks the new snapshot up in the next `silver_to_gold` run."""
from __future__ import annotations

import pendulum
from airflow import DAG
from ais_jobs import DEFAULT_ARGS, loader_task

with DAG(
    dag_id="ingest_weather",
    description="Open-Meteo marine forecast -> bronze/weather_marine",
    schedule="0 */6 * * *",
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ais", "reference", "bronze"],
    doc_md=__doc__,
) as dag:
    loader_task("load_weather", "weather.py")
