"""Unit tests for streaming/spark_stream/transformations.py.

Need PySpark and Java, so they skip on the dev host. Run in the Jupyter container (Python 3.8):

    docker compose --profile notebooks run --rm --no-deps jupyter \
        python3 -m pytest /workspace/tests/unit/test_stream_transformations.py -q
"""
import json
import shutil
import sys
from datetime import datetime
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
if shutil.which("java") is None:
    pytest.skip("Java not available", allow_module_level=True)

ROOT = Path(__file__).resolve().parents[2]
if not (ROOT / "streaming").exists():  # jupyter container mounts only /workspace/{batch,tests}
    ROOT = Path("/workspace")
for p in (ROOT / "batch" / "spark_jobs", ROOT / "streaming" / "spark_stream"):
    sys.path.insert(0, str(p))

import transformations as tx  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

KAFKA_SCHEMA = "topic string, partition int, offset long, timestamp timestamp, value binary"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("stream-transform-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def pos(mmsi, lat, lon, ts):
    body = {"NavigationalStatus": 0, "RateOfTurn": 0, "Sog": 5.0, "PositionAccuracy": True,
            "Longitude": lon, "Latitude": lat, "Cog": 90.0, "TrueHeading": 90, "Timestamp": 10}
    return {
        "MetaData": {"MMSI": mmsi, "ShipName": "TEST", "latitude": lat, "longitude": lon, "time_utc": ts},
        "MessageType": "PositionReport",
        "Message": {"PositionReport": body},
    }


def kafka(spark, payloads):
    rows = [
        ("ais.raw", 0, i, datetime(2026, 11, 14, 13, 0, 0),
         bytearray((p if isinstance(p, str) else json.dumps(p)).encode()))
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def ts(sec):
    return "2026-11-14 12:41:%02d.000000000 +0000 UTC" % sec


def test_parse_positions_splits_valid_and_rejects(spark):
    df = kafka(spark, [pos(244180270, 52.0, 5.0, ts(1)), pos(244180271, 91.0, 5.0, ts(2)), "not json"])
    valid, rejects = tx.parse_positions(df)
    assert [r["mmsi"] for r in valid.collect()] == [244180270]
    # unparseable JSON is not a position reject; the stream counts it as skipped (input - valid - rejected)
    assert [r["reason"] for r in rejects.collect()] == ["invalid_position"]


def test_latest_per_vessel_keeps_newest_event(spark):
    df = kafka(spark, [pos(244180270, 52.0, 5.0, ts(5)), pos(244180270, 53.0, 6.0, ts(9)),
                       pos(244180270, 54.0, 7.0, ts(2)), pos(244180271, 10.0, 10.0, ts(1))])
    valid, _ = tx.parse_positions(df)
    rows = {r["mmsi"]: r for r in tx.latest_per_vessel(valid).collect()}
    assert len(rows) == 2
    assert rows[244180270]["lat"] == 53.0


def ports(spark):
    return spark.createDataFrame(
        [(1, "ROTTERDAM", 51.95, 4.14), (2, "ANTWERP", 51.27, 4.30)],
        "port_id long, name string, lat double, lon double",
    )


def test_geofence_tags_nearest_port_within_radius(spark):
    df = kafka(spark, [pos(244180270, 51.96, 4.15, ts(1)),   # ~1.4 km from Rotterdam
                       pos(244180271, 52.50, 3.00, ts(1)),   # open sea
                       pos(244180272, 51.97, 4.35, ts(1))])  # ~15 km: outside a 5 km radius
    valid, _ = tx.parse_positions(df)
    out = {r["mmsi"]: r for r in tx.add_port_geofence(tx.latest_per_vessel(valid), ports(spark), 5.0).collect()}
    assert out[244180270]["in_port"] is True and out[244180270]["port_name"] == "ROTTERDAM"
    assert 0 < out[244180270]["port_distance_km"] < 3
    assert out[244180271]["in_port"] is False and out[244180271]["port_id"] is None
    assert out[244180272]["in_port"] is False
    assert len(out) == 3  # vessels outside any geofence are kept


def test_geofence_picks_closest_when_several_in_range(spark):
    p = spark.createDataFrame(
        [(1, "FAR", 51.99, 4.00), (2, "NEAR", 51.96, 4.001)], "port_id long, name string, lat double, lon double"
    )
    valid, _ = tx.parse_positions(kafka(spark, [pos(244180270, 51.96, 4.0, ts(1))]))
    (row,) = tx.add_port_geofence(valid, p, 10.0).collect()
    assert row["port_name"] == "NEAR"


def test_geofence_disabled_without_ports(spark):
    valid, _ = tx.parse_positions(kafka(spark, [pos(244180270, 51.96, 4.15, ts(1))]))
    (row,) = tx.add_port_geofence(valid, None, 5.0).collect()
    assert row["in_port"] is False and row["port_id"] is None


def test_staging_columns_match_serving_tables(spark):
    valid, _ = tx.parse_positions(kafka(spark, [pos(244180270, 51.96, 4.15, ts(1))]))
    geo = tx.add_port_geofence(tx.latest_per_vessel(valid), ports(spark), 5.0)
    assert tuple(tx.vessel_latest_rows(geo).columns) == tx.VESSEL_LATEST_COLUMNS
    assert tuple(tx.position_history_rows(valid).columns) == tx.POSITION_HISTORY_COLUMNS
