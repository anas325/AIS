-- Runs once on first start of the postgres container (database "ais" already exists).
CREATE DATABASE airflow;

-- Serving layer for the Grafana / dashboard (written by the Spark streaming job).
CREATE SCHEMA IF NOT EXISTS serving;
CREATE SCHEMA IF NOT EXISTS analytics;  -- dbt target
