"""Streaming transformations as pure DataFrame functions (no I/O, no UDFs).

Python 3.8 compatible (the compose Spark image's Python). Parsing and cleaning are *reused*
from batch/spark_jobs/silver_transforms.py, so the serving layer and silver apply identical rules
(sentinel values -> null, MMSI/position validation). The caller must put that directory on
sys.path (job.py and the unit tests do).
"""
from __future__ import annotations

from typing import Optional, Tuple

import silver_transforms as st
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

EARTH_RADIUS_KM = 6371.0088
KM_PER_DEGREE_LAT = 111.32

VESSEL_LATEST_COLUMNS = (
    "mmsi",
    "ship_name",
    "lat",
    "lon",
    "sog_knots",
    "cog_deg",
    "heading_deg",
    "nav_status",
    "event_ts",
    "port_id",
    "port_name",
    "port_distance_km",
    "in_port",
)
POSITION_HISTORY_COLUMNS = (
    "mmsi",
    "event_ts",
    "lat",
    "lon",
    "sog_knots",
    "cog_deg",
    "heading_deg",
    "nav_status",
)


def kafka_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Kafka source rows -> the bronze shape silver_transforms.parse_ais expects."""
    return kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("ingested_at"),
        F.col("value").cast("string").alias("payload"),
    )


def parse_positions(kafka_df: DataFrame) -> Tuple[DataFrame, DataFrame]:
    """Kafka rows -> (valid positions, rejects), exactly as the silver job classifies them."""
    return st.positions(st.parse_ais(kafka_to_bronze(kafka_df)))


def latest_per_vessel(valid: DataFrame) -> DataFrame:
    """Newest position per MMSI (ties on event time broken by Kafka offset)."""
    w = Window.partitionBy("mmsi").orderBy(F.col("event_ts").desc(), F.col("kafka_offset").desc())
    return valid.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def haversine_km(lat1: F.Column, lon1: F.Column, lat2: F.Column, lon2: F.Column) -> F.Column:
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    # rounding can push `a` a hair above 1, which would make asin return NaN
    return F.lit(2 * EARTH_RADIUS_KM) * F.asin(F.sqrt(F.least(a, F.lit(1.0))))


def add_port_geofence(
    vessels: DataFrame, ports: Optional[DataFrame], radius_km: float
) -> DataFrame:
    """Tag each vessel with its nearest port within radius_km.

    Adds port_id, port_name, port_distance_km and in_port. `ports` needs port_id, name, lat, lon
    (silver `ports`); pass None to skip geofencing (all vessels get in_port = false). The join is
    a broadcast latitude-band prefilter followed by an exact haversine check; the ports table is a
    few thousand rows, so no spatial index is needed.
    """
    if ports is None:
        return (
            vessels.withColumn("port_id", F.lit(None).cast("long"))
            .withColumn("port_name", F.lit(None).cast("string"))
            .withColumn("port_distance_km", F.lit(None).cast("double"))
            .withColumn("in_port", F.lit(False))
        )
    p = ports.select(
        F.col("port_id").cast("long").alias("port_id"),
        F.col("name").alias("port_name"),
        F.col("lat").alias("port_lat"),
        F.col("lon").alias("port_lon"),
    )
    band = radius_km / KM_PER_DEGREE_LAT
    candidates = (
        vessels.select("mmsi", "lat", "lon")
        .join(F.broadcast(p), F.abs(F.col("lat") - F.col("port_lat")) <= band, "inner")
        .withColumn(
            "port_distance_km",
            haversine_km(F.col("lat"), F.col("lon"), F.col("port_lat"), F.col("port_lon")),
        )
        .where(F.col("port_distance_km") <= radius_km)
    )
    w = Window.partitionBy("mmsi").orderBy(F.col("port_distance_km"), F.col("port_id"))
    nearest = (
        candidates.withColumn("_rn", F.row_number().over(w))
        .where(F.col("_rn") == 1)
        .select("mmsi", "port_id", "port_name", "port_distance_km")
    )
    return vessels.join(nearest, "mmsi", "left").withColumn("in_port", F.col("port_id").isNotNull())


def vessel_latest_rows(latest: DataFrame) -> DataFrame:
    """Columns of serving.stg_vessel_latest, in order."""
    return latest.select(*VESSEL_LATEST_COLUMNS)


def position_history_rows(valid: DataFrame) -> DataFrame:
    """Columns of serving.stg_position_history; one row per (mmsi, event_ts)."""
    return valid.select(*POSITION_HISTORY_COLUMNS).dropDuplicates(["mmsi", "event_ts"])
