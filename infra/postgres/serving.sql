-- Serving layer written by the Spark streaming job (streaming/spark_stream/job.py) and read by
-- Grafana. Idempotent: mounted into the postgres init dir (fresh volume) AND executed by the job on
-- every start, so existing volumes pick up new tables without `docker compose down -v`.
CREATE SCHEMA IF NOT EXISTS serving;

-- One row per vessel: its most recent valid position (upserted; older events never overwrite newer).
CREATE TABLE IF NOT EXISTS serving.vessel_latest (
    mmsi             bigint PRIMARY KEY,
    ship_name        text,
    lat              double precision NOT NULL,
    lon              double precision NOT NULL,
    sog_knots        double precision,
    cog_deg          double precision,
    heading_deg      integer,
    nav_status       integer,
    event_ts         timestamptz NOT NULL,
    port_id          bigint,            -- nearest World Port Index port within the geofence radius
    port_name        text,
    port_distance_km double precision,
    in_port          boolean NOT NULL DEFAULT false,
    updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS vessel_latest_event_ts_idx ON serving.vessel_latest (event_ts);
CREATE INDEX IF NOT EXISTS vessel_latest_port_idx ON serving.vessel_latest (port_id) WHERE in_port;

-- Recent track points (rolling window, trimmed by the job: HISTORY_RETENTION_HOURS).
CREATE TABLE IF NOT EXISTS serving.position_history (
    mmsi        bigint NOT NULL,
    event_ts    timestamptz NOT NULL,
    lat         double precision NOT NULL,
    lon         double precision NOT NULL,
    sog_knots   double precision,
    cog_deg     double precision,
    heading_deg integer,
    nav_status  integer,
    PRIMARY KEY (mmsi, event_ts)
);
CREATE INDEX IF NOT EXISTS position_history_event_ts_idx ON serving.position_history (event_ts);

-- One row per processed micro-batch: throughput, rejects and end-to-end lag.
CREATE TABLE IF NOT EXISTS serving.stream_metrics (
    batch_id      bigint NOT NULL,
    processed_at  timestamptz NOT NULL DEFAULT now(),
    input_rows    integer NOT NULL,   -- Kafka messages in the batch
    valid_rows    integer NOT NULL,   -- valid position reports
    rejected_rows integer NOT NULL,   -- invalid MMSI / position / time / JSON
    skipped_rows  integer NOT NULL,   -- other message types (static data etc.) and unparseable JSON
    vessels       integer NOT NULL,   -- distinct vessels seen in the batch
    max_event_ts  timestamptz,
    lag_seconds   double precision,   -- processed_at - newest event time in the batch
    duration_ms   integer
);
CREATE INDEX IF NOT EXISTS stream_metrics_processed_at_idx ON serving.stream_metrics (processed_at);

-- Staging tables: the job bulk-loads each batch here over JDBC, then upserts with plain SQL.
CREATE UNLOGGED TABLE IF NOT EXISTS serving.stg_vessel_latest (
    mmsi             bigint,
    ship_name        text,
    lat              double precision,
    lon              double precision,
    sog_knots        double precision,
    cog_deg          double precision,
    heading_deg      integer,
    nav_status       integer,
    event_ts         timestamp,       -- UTC wall clock (Spark TimestampType over JDBC)
    port_id          bigint,
    port_name        text,
    port_distance_km double precision,
    in_port          boolean
);
CREATE UNLOGGED TABLE IF NOT EXISTS serving.stg_position_history (
    mmsi        bigint,
    event_ts    timestamp,
    lat         double precision,
    lon         double precision,
    sog_knots   double precision,
    cog_deg     double precision,
    heading_deg integer,
    nav_status  integer
);
