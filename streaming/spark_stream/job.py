"""Structured Streaming job: Kafka `ais.raw` -> clean + geofence -> Postgres serving schema.

Runs on the compose Spark cluster (`docker compose --profile streaming up -d spark-stream`).
Per micro-batch (foreachBatch):

  1. parse + validate position reports (same rules as silver, see transformations.py)
  2. keep the newest position per vessel, tag it with the nearest port inside the geofence
  3. bulk-load into staging tables over JDBC, then upsert with SQL:
       serving.vessel_latest     upsert; an older event never overwrites a newer one
       serving.position_history  insert ... on conflict do nothing; trimmed to a rolling window
       serving.stream_metrics    one row per batch (throughput, rejects, lag)

Exactly-once is approximated by idempotency: replaying a batch after a crash re-applies the same
upserts. Only the stream_metrics row can be duplicated.

Config (env vars):
    KAFKA_BOOTSTRAP_SERVERS        default kafka:29092
    KAFKA_TOPIC                    default ais.raw
    STREAM_STARTING_OFFSETS        default latest (only used when the checkpoint is empty)
    STREAM_MAX_OFFSETS_PER_TRIGGER default 50000
    STREAM_TRIGGER_SECONDS         default 10
    STREAM_CHECKPOINT              default s3a://silver/_checkpoints/serving_stream
    PORTS_TABLE                    default s3a://silver/ports (silver ports; geofence is skipped if absent)
    GEOFENCE_RADIUS_KM             default 5
    HISTORY_RETENTION_HOURS        default 24 (position_history)
    VESSEL_LATEST_RETENTION_DAYS   default 7 (vessels not heard from for this long are purged)
    METRICS_RETENTION_DAYS         default 7 (stream_metrics)
    POSTGRES_HOST/PORT/DB          default postgres / 5432 / ais
    POSTGRES_USER, POSTGRES_PASSWORD   required
    SERVING_SQL                    default /opt/jobs/serving.sql
    S3_ENDPOINT, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD   MinIO access
"""
from __future__ import annotations

import logging
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.getenv("SILVER_TRANSFORMS_DIR", "/opt/jobs/batch/spark_jobs"))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import transformations as tx  # noqa: E402

log = logging.getLogger("ais.stream")


class Config:
    def __init__(self) -> None:
        env = os.environ
        self.kafka_servers = env.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
        self.topic = env.get("KAFKA_TOPIC", "ais.raw")
        self.starting_offsets = env.get("STREAM_STARTING_OFFSETS", "latest")
        self.max_offsets = env.get("STREAM_MAX_OFFSETS_PER_TRIGGER", "50000")
        self.trigger_seconds = int(env.get("STREAM_TRIGGER_SECONDS", "10"))
        self.checkpoint = env.get("STREAM_CHECKPOINT", "s3a://silver/_checkpoints/serving_stream")
        self.ports_table = env.get("PORTS_TABLE", "s3a://silver/ports")
        self.radius_km = float(env.get("GEOFENCE_RADIUS_KM", "5"))
        self.retention_hours = int(env.get("HISTORY_RETENTION_HOURS", "24"))
        self.vessel_retention_days = int(env.get("VESSEL_LATEST_RETENTION_DAYS", "7"))
        self.metrics_retention_days = int(env.get("METRICS_RETENTION_DAYS", "7"))
        self.serving_sql =env.get("SERVING_SQL", "/opt/jobs/serving.sql")
        self.pg_user = env["POSTGRES_USER"]
        self.pg_password = env["POSTGRES_PASSWORD"]
        self.jdbc_url = "jdbc:postgresql://{}:{}/{}".format(
            env.get("POSTGRES_HOST", "postgres"), env.get("POSTGRES_PORT", "5432"), env.get("POSTGRES_DB", "ais")
        )


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("ais-serving-stream")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")  # micro-batches are small
        .getOrCreate()
    )


# --------------------------------------------------------------------------- Postgres helpers
def run_sql(spark: SparkSession, cfg: Config, sql: str) -> None:
    """Run SQL on the driver through the JVM's JDBC driver (no Python Postgres client needed)."""
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", cfg.pg_user)
    props.setProperty("password", cfg.pg_password)
    conn = jvm.org.postgresql.Driver().connect(cfg.jdbc_url, props)
    try:
        stmt = conn.createStatement()
        try:
            stmt.execute(sql)
        finally:
            stmt.close()
    finally:
        conn.close()


def jdbc_append(df, cfg: Config, table: str) -> None:
    (
        df.write.format("jdbc")
        .option("url", cfg.jdbc_url + "?reWriteBatchedInserts=true")
        .option("dbtable", table)
        .option("user", cfg.pg_user)
        .option("password", cfg.pg_password)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", 5000)
        .mode("append")
        .save()
    )


UPSERT_SQL = """
INSERT INTO serving.vessel_latest AS v
    (mmsi, ship_name, lat, lon, sog_knots, cog_deg, heading_deg, nav_status, event_ts,
     port_id, port_name, port_distance_km, in_port, updated_at)
SELECT mmsi, ship_name, lat, lon, sog_knots, cog_deg, heading_deg, nav_status,
       event_ts AT TIME ZONE 'UTC', port_id, port_name, port_distance_km, in_port, now()
FROM serving.stg_vessel_latest
ON CONFLICT (mmsi) DO UPDATE SET
    ship_name = COALESCE(EXCLUDED.ship_name, v.ship_name),
    lat = EXCLUDED.lat, lon = EXCLUDED.lon, sog_knots = EXCLUDED.sog_knots,
    cog_deg = EXCLUDED.cog_deg, heading_deg = EXCLUDED.heading_deg, nav_status = EXCLUDED.nav_status,
    event_ts = EXCLUDED.event_ts, port_id = EXCLUDED.port_id, port_name = EXCLUDED.port_name,
    port_distance_km = EXCLUDED.port_distance_km, in_port = EXCLUDED.in_port, updated_at = now()
WHERE EXCLUDED.event_ts > v.event_ts;

INSERT INTO serving.position_history
    (mmsi, event_ts, lat, lon, sog_knots, cog_deg, heading_deg, nav_status)
SELECT mmsi, event_ts AT TIME ZONE 'UTC', lat, lon, sog_knots, cog_deg, heading_deg, nav_status
FROM serving.stg_position_history
ON CONFLICT (mmsi, event_ts) DO NOTHING;
"""

# Runs after every non-empty batch (also when it had no valid positions).
CLEANUP_SQL = """
DELETE FROM serving.position_history WHERE event_ts < now() - interval '{history_hours} hours';
DELETE FROM serving.vessel_latest WHERE event_ts < now() - interval '{vessel_days} days';
DELETE FROM serving.stream_metrics WHERE processed_at < now() - interval '{metrics_days} days';
"""

METRICS_SQL = """
INSERT INTO serving.stream_metrics
    (batch_id, processed_at, input_rows, valid_rows, rejected_rows, skipped_rows, vessels,
     max_event_ts, lag_seconds, duration_ms)
VALUES ({batch_id}, now(), {n_in}, {n_valid}, {n_rejected}, {n_skipped}, {vessels},
        {max_ts}, EXTRACT(EPOCH FROM (now() - {max_ts})), {duration_ms});
"""


# --------------------------------------------------------------------------- batch processing
def load_ports(spark: SparkSession, cfg: Config):
    """Silver ports, or None (geofencing skipped) if the silver job has not produced them yet."""
    try:
        return spark.read.format("delta").load(cfg.ports_table).select("port_id", "name", "lat", "lon")
    except Exception as e:  # noqa: BLE001 - missing table must not stop the stream
        log.warning("ports table %s unavailable (%s); geofence disabled for this batch", cfg.ports_table, type(e).__name__)
        return None


def make_batch_processor(spark: SparkSession, cfg: Config):
    def process(batch_df, batch_id: int) -> None:
        started = time.time()
        batch_df = batch_df.persist()
        valid = rejects = None
        try:
            n_in = batch_df.count()
            if n_in == 0:
                return
            valid, rejects = tx.parse_positions(batch_df)
            valid = valid.persist()
            agg = valid.agg(
                F.count(F.lit(1)).alias("n"),
                F.countDistinct("mmsi").alias("vessels"),
                F.date_format(F.max("event_ts"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("max_ts"),
            ).first()
            n_valid, vessels, max_ts = int(agg["n"]), int(agg["vessels"]), agg["max_ts"]
            n_rejected = rejects.count()
            n_skipped = max(n_in - n_valid - n_rejected, 0)

            if n_valid:
                latest = tx.add_port_geofence(tx.latest_per_vessel(valid), load_ports(spark, cfg), cfg.radius_km)
                run_sql(spark, cfg, "TRUNCATE serving.stg_vessel_latest, serving.stg_position_history")
                jdbc_append(tx.vessel_latest_rows(latest), cfg, "serving.stg_vessel_latest")
                jdbc_append(tx.position_history_rows(valid), cfg, "serving.stg_position_history")
                run_sql(spark, cfg, UPSERT_SQL)
            run_sql(
                spark,
                cfg,
                CLEANUP_SQL.format(
                    history_hours=cfg.retention_hours,
                    vessel_days=cfg.vessel_retention_days,
                    metrics_days=cfg.metrics_retention_days,
                ),
            )

            max_ts_sql = "'{} +00'::timestamptz".format(max_ts) if max_ts else "NULL::timestamptz"
            run_sql(
                spark,
                cfg,
                METRICS_SQL.format(
                    batch_id=int(batch_id),
                    n_in=n_in,
                    n_valid=n_valid,
                    n_rejected=n_rejected,
                    n_skipped=n_skipped,
                    vessels=vessels,
                    max_ts=max_ts_sql,
                    duration_ms=int((time.time() - started) * 1000),
                ),
            )
            if n_rejected:
                reasons = {r["reason"]: r["count"] for r in rejects.groupBy("reason").count().collect()}
                log.info("batch %s: rejected %s", batch_id, reasons)
            log.info(
                "batch %s: in=%d valid=%d rejected=%d skipped=%d vessels=%d (%.1fs)",
                batch_id, n_in, n_valid, n_rejected, n_skipped, vessels, time.time() - started,
            )
        finally:
            if valid is not None:
                valid.unpersist()
            batch_df.unpersist()

    return process


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Config()
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    with open(cfg.serving_sql, encoding="utf-8") as f:
        run_sql(spark, cfg, f.read())
    log.info("serving schema ready")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_servers)
        .option("subscribe", cfg.topic)
        .option("startingOffsets", cfg.starting_offsets)
        .option("maxOffsetsPerTrigger", cfg.max_offsets)
        .option("failOnDataLoss", "false")  # topic retention is 24h; do not die if offsets expired
        .load()
    )
    query = (
        kafka.writeStream.queryName("ais_serving")
        .foreachBatch(make_batch_processor(spark, cfg))
        .option("checkpointLocation", cfg.checkpoint)
        .trigger(processingTime="{} seconds".format(cfg.trigger_seconds))
        .start()
    )
    log.info("streaming from %s (%s) -> %s", cfg.topic, cfg.kafka_servers, cfg.jdbc_url)
    query.awaitTermination()


if __name__ == "__main__":
    main()
