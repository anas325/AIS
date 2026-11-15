"""Bronze -> silver batch job. Runs on the compose Spark cluster via spark-submit
(`docker compose --profile jobs run --rm bronze-to-silver`).

Silver tables (Delta, s3a://silver/):

    ais_positions          typed, cleaned position reports   partitioned by event_date
    ais_static             typed vessel static/voyage events  partitioned by event_date
    ais_quarantine         rejected AIS messages + reason     partitioned by rejected_date
    ports                  typed World Port Index, 1 row per port_id        (full refresh)
    locodes                typed UN/LOCODE with parsed lat/lon              (full refresh)
    weather_marine_hourly  hourly marine forecast per port x issue time     partitioned by forecast_date

Idempotency:
  * AIS is incremental. The watermark (max bronze ingested_at processed) lives in
    silver/_run_state. Each run re-reads from `watermark - lookback` and inserts only rows whose
    (kafka_topic, kafka_partition, kafka_offset) is not in the target yet (Delta MERGE ... WHEN NOT
    MATCHED), so re-runs, overlaps and crashes between the writes and the watermark update are safe.
  * Weather is incremental per forecast snapshot, merged on (port_id, valid_time, forecast_issued_at).
  * Ports and locodes are rebuilt from the latest bronze snapshot each run.

Usage: bronze_to_silver.py [--only ais,ports,locodes,weather] [--full-refresh] [--lookback-hours N]
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import silver_transforms as st

log = logging.getLogger("ais.silver")

BRONZE = "s3a://bronze"
SILVER = "s3a://silver"
STATE_PATH = SILVER + "/_run_state"
TARGETS = ("ais", "ports", "locodes", "weather")


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("bronze-to-silver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


# --------------------------------------------------------------------------- Delta helpers
def is_delta(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def load(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def is_empty(df: DataFrame) -> bool:
    return len(df.limit(1).collect()) == 0


def latest_snapshot(df: DataFrame) -> DataFrame:
    """Batch bronze tables append full snapshots; keep the newest."""
    newest = df.agg(F.max("fetched_at")).first()[0]
    return df.where(F.col("fetched_at") == F.lit(newest))


def overwrite(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def _last_metric(spark: SparkSession, path: str, *names: str) -> int:
    metrics = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").first()[0]
    for name in names:
        if name in metrics:
            return int(metrics[name])
    return 0


def append_new(
    spark: SparkSession, df: DataFrame, path: str, keys: list, partition_col: str
) -> int:
    """Insert rows whose key is not in the target yet; returns rows inserted. Idempotent.

    The MERGE condition names the partition values present in `df` so Delta only scans
    those partitions of the target.
    """
    df = df.dropDuplicates(keys).persist()
    try:
        if is_empty(df):
            return 0
        if not is_delta(spark, path):
            df.write.format("delta").partitionBy(partition_col).save(path)
            return _last_metric(spark, path, "numOutputRows")
        dates = sorted(str(r[0]) for r in df.select(partition_col).distinct().collect())
        on = " AND ".join("t.{0} = s.{0}".format(k) for k in keys)
        on += " AND t.{} IN ({})".format(
            partition_col, ", ".join("DATE'{}'".format(d) for d in dates)
        )
        df.createOrReplaceTempView("_updates")
        spark.sql(
            "MERGE INTO delta.`{}` t USING _updates s ON {} "
            "WHEN NOT MATCHED THEN INSERT *".format(path, on)
        )
        return _last_metric(spark, path, "numTargetRowsInserted")
    finally:
        df.unpersist()


# --------------------------------------------------------------------------- run state
def read_watermark(spark: SparkSession):
    """Watermark as a formatted string (kept in Spark's timezone, never a Python datetime)."""
    if not is_delta(spark, STATE_PATH):
        return None
    row = (
        load(spark, STATE_PATH)
        .where(F.col("job") == "ais")
        .select(F.date_format("watermark", "yyyy-MM-dd HH:mm:ss.SSSSSS"))
        .first()
    )
    return row[0] if row else None


def write_watermark(spark: SparkSession, parsed: DataFrame) -> None:
    state = parsed.agg(F.max("bronze_ingested_at").alias("watermark")).select(
        F.lit("ais").alias("job"), "watermark", F.current_timestamp().alias("updated_at")
    )
    overwrite(state, STATE_PATH)


# --------------------------------------------------------------------------- jobs
def run_ais(spark: SparkSession, full_refresh: bool, lookback_hours: int) -> None:
    bronze = load(spark, BRONZE + "/ais_raw")
    watermark = None if full_refresh else read_watermark(spark)
    if watermark is not None:
        since = F.to_timestamp(F.lit(watermark)) - F.expr("INTERVAL {} HOURS".format(lookback_hours))
        bronze = bronze.where(F.col("ingest_date") >= F.date_format(since, "yyyy-MM-dd")).where(
            F.col("ingested_at") >= since
        )
        log.info("ais: incremental from watermark %s minus %dh", watermark, lookback_hours)
    else:
        log.info("ais: full read of bronze")

    parsed = st.parse_ais(bronze).persist()
    try:
        n = parsed.count()
        if n == 0:
            log.info("ais: no new bronze rows")
            return
        log.info("ais: read %d bronze rows", n)

        pos, pos_rej = st.positions(parsed)
        sta, sta_rej = st.static_data(parsed)
        rejects = pos_rej.unionByName(sta_rej).unionByName(st.unparseable(parsed))
        key = ["kafka_topic", "kafka_partition", "kafka_offset"]

        log.info("ais_positions: +%d", append_new(spark, pos, SILVER + "/ais_positions", key, "event_date"))
        log.info("ais_static: +%d", append_new(spark, sta, SILVER + "/ais_static", key, "event_date"))
        log.info(
            "ais_quarantine: +%d",
            append_new(spark, rejects, SILVER + "/ais_quarantine", key, "rejected_date"),
        )

        for row in st.unhandled_counts(parsed).collect():
            log.info("ais: not modelled (skipped): %s x %d", row["message_type"], row["count"])

        write_watermark(spark, parsed)  # last, so a failure above just causes a safe re-merge
    finally:
        parsed.unpersist()


def run_ports(spark: SparkSession) -> None:
    src = latest_snapshot(load(spark, BRONZE + "/ports_wpi"))
    out = st.ports(src)
    overwrite(out, SILVER + "/ports")
    log.info("ports: %d rows", load(spark, SILVER + "/ports").count())


def run_locodes(spark: SparkSession) -> None:
    src = latest_snapshot(load(spark, BRONZE + "/ports_unlocode"))
    overwrite(st.locodes(src), SILVER + "/locodes")
    log.info("locodes: %d rows", load(spark, SILVER + "/locodes").count())


def run_weather(spark: SparkSession) -> None:
    path = SILVER + "/weather_marine_hourly"
    bronze = load(spark, BRONZE + "/weather_marine")
    if is_delta(spark, path):
        last = load(spark, path).agg(F.max("forecast_issued_at").alias("_last"))
        bronze = (
            bronze.crossJoin(F.broadcast(last))
            .where(F.col("_last").isNull() | (F.col("fetched_at") > F.col("_last")))
            .drop("_last")
        )
    keys = ["port_id", "valid_time", "forecast_issued_at"]
    inserted = append_new(spark, st.weather_hourly(bronze), path, keys, "forecast_date")
    log.info("weather_marine_hourly: +%d", inserted)


def main(argv: list) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--only", default=",".join(TARGETS), help="comma-separated subset of: " + ", ".join(TARGETS))
    ap.add_argument("--full-refresh", action="store_true", help="ignore the AIS watermark and re-read all bronze")
    ap.add_argument("--lookback-hours", type=int, default=1, help="re-read this far behind the AIS watermark")
    args = ap.parse_args(argv)

    targets = [t.strip() for t in args.only.split(",") if t.strip()]
    unknown = sorted(set(targets) - set(TARGETS))
    if unknown:
        ap.error("unknown target(s): " + ", ".join(unknown))

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if "ais" in targets:
            run_ais(spark, args.full_refresh, args.lookback_hours)
        if "ports" in targets:
            run_ports(spark)
        if "locodes" in targets:
            run_locodes(spark)
        if "weather" in targets:
            run_weather(spark)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
