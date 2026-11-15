"""Unit tests for batch/spark_jobs/silver_transforms.py.

They need PySpark and Java, which the dev host lacks, so they skip there. Run them in the
Jupyter container (Spark in local mode, Python 3.8, so keep this file 3.8-compatible):

    docker compose --profile notebooks run --rm --no-deps jupyter \
        python3 -m pytest /workspace/tests/unit/test_silver_transforms.py -q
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

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "batch" / "spark_jobs"))

import silver_transforms as st  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

BRONZE_SCHEMA = (
    "kafka_topic string, kafka_partition int, kafka_offset long, ingested_at timestamp, payload string"
)
TS = "2026-11-14 12:41:10.396849802 +0000 UTC"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .appName("silver-transform-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def bronze(spark, payloads):
    rows = [
        ("ais.raw", 0, i, datetime(2026, 11, 14, 13, 0, 0), p if isinstance(p, str) else json.dumps(p))
        for i, p in enumerate(payloads)
    ]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def envelope(message_type, body, mmsi=244180270, time_utc=TS, name="ROMANCE"):
    return {
        "MetaData": {"MMSI": mmsi, "ShipName": name, "latitude": 52.0, "longitude": 5.0, "time_utc": time_utc},
        "MessageType": message_type,
        "Message": {message_type: body},
    }


def position(mmsi=244180270, lat=52.07938, lon=5.08135, sog=6.9, cog=348.2, heading=511,
             status=0, rot=-128, second=10, time_utc=TS):
    body = {"NavigationalStatus": status, "RateOfTurn": rot, "Sog": sog, "PositionAccuracy": True,
            "Longitude": lon, "Latitude": lat, "Cog": cog, "TrueHeading": heading, "Timestamp": second}
    return envelope("PositionReport", body, mmsi=mmsi, time_utc=time_utc)


def parse(spark, payloads):
    return st.parse_ais(bronze(spark, payloads))


def collect(df):
    return [r.asDict() for r in df.collect()]


# ------------------------------------------------------------------ positions
def test_valid_class_a_position_is_cleaned_and_typed(spark):
    valid, rejects = st.positions(parse(spark, [position()]))
    (row,) = collect(valid.withColumn("ts", F.date_format("event_ts", "yyyy-MM-dd HH:mm:ss.SSSSSS")))
    assert rejects.count() == 0
    assert row["mmsi"] == 244180270
    assert row["ts"] == "2026-11-14 12:41:10.396849"
    assert str(row["event_date"]) == "2026-11-14"
    assert row["sog_knots"] == 6.9 and row["cog_deg"] == 348.2
    assert row["heading_deg"] is None  # 511 = not available
    assert row["rate_of_turn"] is None  # -128 = not available
    assert row["nav_status"] == 0
    assert row["ship_name"] == "ROMANCE"
    assert row["kafka_offset"] == 0


def test_not_available_sentinels_become_null(spark):
    p = position(sog=102.3, cog=360, heading=511, status=15, rot=-128, second=60)
    (row,) = collect(st.positions(parse(spark, [p]))[0])
    assert row["sog_knots"] is None
    assert row["cog_deg"] is None
    assert row["heading_deg"] is None
    assert row["nav_status"] is None
    assert row["rate_of_turn"] is None
    assert row["report_second"] is None


def test_real_heading_and_turn_rate_are_kept(spark):
    (row,) = collect(st.positions(parse(spark, [position(heading=90, rot=-20, second=0)]))[0])
    assert row["heading_deg"] == 90 and row["rate_of_turn"] == -20 and row["report_second"] == 0


def test_class_b_has_no_nav_status_or_rot(spark):
    body = {"Sog": 0, "Cog": 212.3, "Latitude": 51.9, "Longitude": 4.55, "TrueHeading": 511,
            "Timestamp": 10, "PositionAccuracy": False}
    p = envelope("StandardClassBPositionReport", body, name="")
    (row,) = collect(st.positions(parse(spark, [p]))[0])
    assert row["message_type"] == "StandardClassBPositionReport"
    assert row["nav_status"] is None and row["rate_of_turn"] is None
    assert row["ship_name"] is None  # empty name -> null
    assert row["sog_knots"] == 0.0


def test_position_rejects_and_reasons(spark):
    payloads = [
        position(mmsi=970010001),  # AIS-SART, not a vessel MMSI
        position(lat=91.0, lon=181.0),  # "not available" position
        position(lat=0.0, lon=0.0),  # null island
        position(time_utc="garbage"),
        position(),  # the only good one
    ]
    valid, rejects = st.positions(parse(spark, payloads))
    reasons = {r["kafka_offset"]: r["reason"] for r in collect(rejects)}
    assert valid.count() == 1
    assert reasons == {0: "invalid_mmsi", 1: "invalid_position", 2: "invalid_position", 3: "missing_event_time"}
    sample = collect(rejects)[0]
    assert sample["payload"] and str(sample["rejected_date"]) == "2026-11-14"


def test_unparseable_and_unhandled(spark):
    payloads = ["not json", {"foo": "valid json, no MessageType"},
                {"MessageType": "SubscriptionConfirmation", "Message": {}}, position()]
    parsed = parse(spark, payloads)
    rej = collect(st.unparseable(parsed))
    assert sorted(r["kafka_offset"] for r in rej) == [0, 1]  # neither may be silently dropped
    assert {r["reason"] for r in rej} == {"unparseable_json"}
    assert {r["message_type"]: r["count"] for r in collect(st.unhandled_counts(parsed))} == {
        "SubscriptionConfirmation": 1
    }


# ------------------------------------------------------------------ static data
def ship_static(**kw):
    body = {"Name": "SOLITUDE@@@@@@@@@@", "CallSign": "WDR5086", "ImoNumber": 0, "Type": 37,
            "Dimension": {"A": 11, "B": 9, "C": 5, "D": 1}, "MaximumStaticDraught": 0.0,
            "Destination": "", "Eta": {"Month": 0, "Day": 0, "Hour": 24, "Minute": 60}}
    body.update(kw)
    return envelope("ShipStaticData", body, mmsi=368503590)


def test_ship_static_data_cleaning(spark):
    (row,) = collect(st.static_data(parse(spark, [ship_static()]))[0])
    assert row["name"] == "SOLITUDE"
    assert row["call_sign"] == "WDR5086"
    assert row["imo"] is None  # 0 = unknown
    assert row["ship_type"] == 37
    assert row["length_m"] == 20 and row["beam_m"] == 6
    assert row["draught_m"] is None and row["destination"] is None
    assert row["eta"] is None  # month 0 / hour 24 / minute 60 = not available
    assert row["static_part"] is None


def test_ship_static_data_voyage_fields(spark):
    p = ship_static(ImoNumber=9321483, MaximumStaticDraught=12.5, Destination="ROTTERDAM@@@@",
                    Eta={"Month": 11, "Day": 20, "Hour": 8, "Minute": 30})
    (row,) = collect(st.static_data(parse(spark, [p]))[0])
    assert row["imo"] == 9321483 and row["draught_m"] == 12.5
    assert row["destination"] == "ROTTERDAM" and row["eta"] == "11-20 08:30"


def test_static_data_report_parts(spark):
    part_a = envelope("StaticDataReport", {"PartNumber": False, "ReportA": {"Name": "ZANOZA@@@"},
                      "ReportB": {"CallSign": "", "ShipType": 0, "Dimension": {"A": 0, "B": 0, "C": 0, "D": 0}}},
                      mmsi=339000349)
    part_b = envelope("StaticDataReport", {"PartNumber": True, "ReportA": {"Name": ""},
                      "ReportB": {"CallSign": "ABC123", "ShipType": 36,
                                  "Dimension": {"A": 5, "B": 4, "C": 1, "D": 1}}}, mmsi=339000349)
    rows = {r["static_part"]: r for r in collect(st.static_data(parse(spark, [part_a, part_b]))[0])}
    assert rows["A"]["name"] == "ZANOZA" and rows["A"]["call_sign"] is None and rows["A"]["ship_type"] is None
    assert rows["B"]["name"] is None and rows["B"]["call_sign"] == "ABC123"
    assert rows["B"]["ship_type"] == 36 and rows["B"]["length_m"] == 9 and rows["B"]["beam_m"] == 2


def test_static_data_rejects_bad_mmsi(spark):
    p = ship_static()
    p["MetaData"]["MMSI"] = 12345
    valid, rejects = st.static_data(parse(spark, [p]))
    assert valid.count() == 0
    assert [r["reason"] for r in collect(rejects)] == ["invalid_mmsi"]


# ------------------------------------------------------------------ reference data
def batch_rows(spark, payloads):
    rows = [("src", str(i), json.dumps(p), datetime(2026, 11, 14, 17, 0, 0), "2026-11-14")
            for i, p in enumerate(payloads)]
    return spark.createDataFrame(rows, "source string, record_key string, payload string, fetched_at timestamp, ingest_date string")


def test_ports_typing_cleaning_and_dedup(spark):
    base = {"World_Port_Index_Number": 9240, "Main_Port_Name": "Houston", "UN_LOCODE": "US HOU",
            "Country_Code": "United States", "Harbor_Size": "Large", "Harbor_Type": "River (Tide Gates)",
            "Harbor_Use": "Unknown", "Channel_Depth__m_": 14, "Maximum_Vessel_Length__m_": 0,
            "Pilotage___Compulsory": "Yes", "Facilities___Container": "Unknown",
            "Facilities___LNG_Terminal": "No",
            "Latitude": 29.75, "Longitude": -95.283333, "OBJECTID": 76}
    dup = dict(base, Main_Port_Name="Houston duplicate", OBJECTID=99)
    no_id = dict(base, World_Port_Index_Number=None, OBJECTID=5)
    bad_lat = dict(base, World_Port_Index_Number=1, Latitude=123.0, OBJECTID=6)
    rows = collect(st.ports(batch_rows(spark, [dup, base, no_id, bad_lat])))
    assert len(rows) == 1
    r = rows[0]
    assert r["port_id"] == 9240 and r["name"] == "Houston"  # lowest OBJECTID kept
    assert r["unlocode"] == "USHOU"
    assert r["harbor_use"] is None  # 'Unknown' -> null
    assert r["channel_depth_m"] == 14.0 and r["max_vessel_length_m"] is None  # 0 -> null
    assert r["pilotage_compulsory"] is True  # Yes
    assert r["has_lng_terminal"] is False  # No
    assert r["has_container_facility"] is None  # Unknown stays unknown, not False


def test_locodes_coordinates_and_function_flags(spark):
    payloads = [
        {"Country": "AT", "Location": "RTM", "Name": "Rotenturm", "NameWoDiacritics": "Rotenturm",
         "Subdivision": "", "Status": "RL", "Function": "--3-----", "IATA": "", "Coordinates": "4715N 01614E"},
        {"Country": "BR", "Location": "LAX", "Name": "Lagoa", "NameWoDiacritics": "Lagoa",
         "Subdivision": "PB", "Status": "AA", "Function": "1-3-5--B", "IATA": "", "Coordinates": "0635S 03754W"},
        {"Country": "NL", "Location": "", "Name": ".NETHERLANDS", "Function": "", "Coordinates": ""},
        {"Country": "NL", "Location": "XXX", "Name": "No coords", "Function": "1-------", "Coordinates": ""},
    ]
    rows = {r["locode"]: r for r in collect(st.locodes(batch_rows(spark, payloads)))}
    assert set(rows) == {"ATRTM", "BRLAX", "NLXXX"}  # country header row dropped
    assert rows["ATRTM"]["lat"] == pytest.approx(47.25) and rows["ATRTM"]["lon"] == pytest.approx(16 + 14 / 60)
    assert rows["BRLAX"]["lat"] == pytest.approx(-(6 + 35 / 60)) and rows["BRLAX"]["lon"] == pytest.approx(-(37 + 54 / 60))
    assert rows["BRLAX"]["is_port"] and rows["BRLAX"]["is_road"] and rows["BRLAX"]["is_postal"]
    assert rows["BRLAX"]["is_border_crossing"] and not rows["BRLAX"]["is_airport"]
    assert rows["ATRTM"]["is_road"] and not rows["ATRTM"]["is_port"]
    assert rows["NLXXX"]["lat"] is None and rows["NLXXX"]["is_port"]
    assert rows["ATRTM"]["subdivision"] is None and rows["BRLAX"]["subdivision"] == "PB"


def test_weather_hourly_explode_and_drop_empty_hours(spark):
    hourly = {"time": ["2026-11-14T00:00", "2026-11-14T01:00", "2026-11-14T02:00"],
              "wave_height": [1.5, None, 2.0], "wave_direction": [200, None, 210],
              "wave_period": [6.0, None, 7.0], "swell_wave_height": [None, None, None],
              "swell_wave_direction": [None, None, None], "swell_wave_period": [None, None, None],
              "wind_wave_height": [None, None, None], "ocean_current_velocity": [None, None, 0.5],
              "ocean_current_direction": [None, None, 90], "sea_surface_temperature": [None, None, 11.5]}
    payload = {"location_id": "2235", "requested": {"latitude": 45.5, "longitude": -73.5},
               "response": {"latitude": 45.54, "longitude": -73.54, "hourly": hourly}}
    inland = {"location_id": "1", "requested": {"latitude": 50.0, "longitude": 8.0},
              "response": {"latitude": 50.1, "longitude": 8.1,
                           "hourly": dict(hourly, wave_height=[None] * 3, wave_direction=[None] * 3,
                                          wave_period=[None] * 3, ocean_current_velocity=[None] * 3,
                                          ocean_current_direction=[None] * 3, sea_surface_temperature=[None] * 3)}}
    df = st.weather_hourly(batch_rows(spark, [payload, inland]))
    rows = collect(df.withColumn("vt", F.date_format("valid_time", "yyyy-MM-dd HH:mm")).orderBy("valid_time"))
    assert [r["vt"] for r in rows] == ["2026-11-14 00:00", "2026-11-14 02:00"]  # all-null hour and inland port dropped
    assert all(r["port_id"] == 2235 for r in rows)
    assert rows[0]["wave_height_m"] == 1.5 and rows[1]["current_speed_kmh"] == 0.5
    assert rows[1]["sea_surface_temp_c"] == 11.5 and rows[1]["wave_direction_deg"] == 210.0
    assert [r["lead_hours"] for r in rows] == [-17, -15]  # issued 17:00 UTC; valid times precede it here
    assert str(rows[0]["forecast_date"]) == "2026-11-14"
