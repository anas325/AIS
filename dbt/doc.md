# dbt (silver -> gold)

dbt project that turns the silver Delta tables into the gold layer. It runs on **dbt-duckdb**: DuckDB reads silver in place from MinIO (`delta_scan`), writes each mart as a Parquet file to `s3://gold`, and copies it to Postgres `analytics`. There is no Spark involved and no copy of silver.

## Status

| Component | Path | State |
| --- | --- | --- |
| Project, profile, image | `dbt_project.yml`, `profiles.yml`, `Dockerfile` | Implemented |
| Sources (silver Delta) | `models/staging/_sources.yml` | Implemented |
| Staging (5 views) | `models/staging/stg_*.sql` | Implemented |
| Intermediate (4 tables) | `models/intermediate/int_*.sql` | Implemented |
| Marts (2 dims, 4 facts) | `models/marts/` | Implemented |
| Seed | `seeds/port_geofence_radius.csv` | Implemented |
| Tests | schema YAML + `tests/*.sql` (48 data tests) | Implemented |
| Compose service | `docker-compose.yml`, service `dbt`, profile `jobs` | Implemented |
| Airflow DAG `silver_to_gold` | `airflow/dags/silver_to_gold.py` | Implemented; runs `dbt build` hourly after the silver job (see `airflow/doc.md`) |

**Verified live (2026-11-15):** `dbt build` ran against the real silver tables: 64 of 64 steps passed (1 seed, 5 views, 4 tables, 6 gold models, 48 tests). Silver positions (8,934) equal gold `fct_vessel_positions` (8,934), and all 6 Parquet files landed in `s3://gold`. The data set is small and shallow (about 1.2 positions per vessel per day), so the visit, dwell and distance logic is only lightly exercised on real data.

## Layers

| Layer | Models | Materialization |
| --- | --- | --- |
| staging | `stg_ais_positions`, `stg_ais_static`, `stg_ports`, `stg_locodes`, `stg_weather_marine_hourly` | view over silver |
| intermediate | `int_vessel_static_latest`, `int_position_port_matches`, `int_port_visits`, `int_weather_latest_forecast` | table in the DuckDB catalogue |
| marts | see below | `external` Parquet in `s3://gold/<model>.parquet` |

### Marts

| Model | Grain | Notes |
| --- | --- | --- |
| `dim_vessel` | MMSI | Latest non-null static attributes (class B static arrives in parts), `ship_category`, first/last seen. Includes vessels seen only in positions. |
| `dim_port` | WPI `port_id` | Port attributes, `geofence_radius_km`, LOCODE `subdivision`/`iata`. |
| `fct_vessel_positions` | one position report | `port_id` and `distance_to_port_km` when inside a geofence, `nav_status_desc`. |
| `fct_port_calls` | one vessel visit to a port geofence | `dwell_hours`, `is_open` (still inside as of the latest data, so dwell is provisional). |
| `fct_port_daily_traffic` | port x day | Vessels present, arrivals, departures, average dwell, daily weather summary. Only days with traffic appear. |
| `fct_vessel_daily_activity` | vessel x day | Positions, speed, stationary share, distance in nautical miles, port arrivals. |

### Postgres serving copy

Every mart is also copied to `analytics.<model>` in the `ais` Postgres database (for Grafana, Superset, Power BI). `s3://gold` stays the source of truth. A `post-hook` (`macros/publish.sql`) does `create or replace table pg.analytics.<model> as select * from <model>`, using the Postgres catalogue attached as `pg` in `profiles.yml`. It is a full replace per run, and the hook runs with `transaction: false` because DuckDB cannot write two attached databases in one transaction (so Parquet and Postgres are not updated atomically together). Skip it with `--vars '{publish_to_postgres: false}'`. Postgres must be reachable for every dbt command, since the catalogue is attached at connection time. Verified live: row counts in `analytics.*` equal the Parquet marts. There are no indexes or grants on these tables yet. The Grafana dashboard `ais-gold` (see `infra/doc.md`) reads them through the `gold-db` datasource.

### How the geometry works

- **Geofence:** a position belongs to the nearest port within `radius_km` of the port point. The radius comes from the `port_geofence_radius` seed by harbor size (Large 10, Medium 6, Small 4, Very Small 2), else `default_geofence_radius_km`. A lat/lon bounding box prefilters the join, then haversine (`macros/geo.sql`) decides.
- **Port call:** gaps-and-islands per vessel and port. A new call starts when the vessel is unseen in the geofence for `visit_gap_hours`.
- **Distance:** sum of great-circle legs between consecutive positions, skipping legs across gaps longer than `max_track_gap_minutes` and legs implying more than `max_plausible_speed_knots`.
- **Weather:** per port and valid hour, the most recently issued forecast wins.

## Configuration

Vars in `dbt_project.yml` (override with `--vars '{visit_gap_hours: 12}'`): `default_geofence_radius_km` (5), `visit_gap_hours` (6), `max_track_gap_minutes` (60), `max_plausible_speed_knots` (60).

Environment (set by compose): `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `S3_ENDPOINT_HOST` (default `minio:9000`), `POSTGRES_USER`, `POSTGRES_PASSWORD`, optional `POSTGRES_HOST` (default `postgres`) and `DBT_DUCKDB_PATH`. The profile creates a DuckDB S3 secret from these; no new `.env` variables.

## Running

```bash
docker compose --profile jobs run --rm dbt build          # seed + run + test everything
docker compose --profile jobs run --rm dbt run --select marts
docker compose --profile jobs run --rm dbt test
docker compose --profile jobs run --rm dbt build --select +fct_port_calls
```

The project is mounted read-only; build artefacts, logs, the DuckDB catalogue and the downloaded DuckDB extensions live in the `dbt-state` volume. The first run downloads the `httpfs` and `delta` extensions. Run the silver job first, since dbt reads whatever is in silver.

## Known gaps

- **Gold is Parquet, not Delta.** dbt-duckdb writes Parquet. Each run rewrites every mart in full (no incremental, no partitioning). Fine at this volume; revisit with incremental `delete+insert` or partitioned output as data grows. Readers see a file replaced in place, not an atomic table swap.
- **Scheduled hourly** by the Airflow `silver_to_gold` DAG, which rewrites every mart each run.
- **Port geofence is a radius**, not a polygon.
- **Sparse AIS means thin visits.** A vessel seen once in a geofence is a one-position call with zero dwell.
- **No flag state.** `dim_vessel` has no MID-to-country mapping yet.
- **No `dim_date`**, and no BI consumer is wired to gold yet (Superset/Power BI planned).
- The `dbt debug` command reports a git error; ignore it, the project has no packages.
