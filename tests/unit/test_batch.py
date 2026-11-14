import json
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingestion" / "batch"))

import common  # noqa: E402
import ports  # noqa: E402
import weather  # noqa: E402

NOW = datetime(2026, 11, 14, 10, 30, tzinfo=UTC)


def test_build_rows_serialises_payload_and_partition():
    rows = common.build_rows("src", [("k1", {"a": "é", "b": 1})], NOW)
    assert rows == [
        {
            "source": "src",
            "record_key": "k1",
            "payload": '{"a":"é","b":1}',
            "fetched_at": NOW,
            "ingest_date": "2026-11-14",
        }
    ]


def test_rows_to_table_schema():
    table = common.rows_to_table(common.build_rows("s", [("k", {})], NOW))
    assert table.schema.names == common.BATCH_SCHEMA.names
    assert table.num_rows == 1


def test_write_bronze_rejects_empty_snapshot():
    with pytest.raises(RuntimeError):
        common.write_bronze("t", [])


def test_wpi_items_key_is_port_number_without_decimal():
    items = ports.wpi_items(
        [
            {"OBJECTID": 1, "World_Port_Index_Number": 31260.0, "Main_Port_Name": "ROTTERDAM"},
            {"OBJECTID": 2, "World_Port_Index_Number": None},
        ]
    )
    assert [k for k, _ in items] == ["31260", "objectid:2"]


def test_locode_items_key_and_country_header_rows():
    items = ports.locode_items(
        [
            {"Country": "NL", "Location": "RTM", "Name": "Rotterdam"},
            {"Country": "NL", "Location": "", "Name": ".NETHERLANDS"},
        ]
    )
    assert items[0][0] == "NLRTM"
    assert items[1][0] == "NL:row1"


PORTS = [
    {"World_Port_Index_Number": 3.0, "Harbor_Size": "Large", "Latitude": 1.0, "Longitude": 2.0},
    {"World_Port_Index_Number": 1.0, "Harbor_Size": "Large", "Latitude": 3.0, "Longitude": 4.0},
    {"World_Port_Index_Number": 2.0, "Harbor_Size": "Small", "Latitude": 5.0, "Longitude": 6.0},
    {"World_Port_Index_Number": 4.0, "Harbor_Size": "Large", "Latitude": None, "Longitude": 6.0},
    {"World_Port_Index_Number": 5.0, "Harbor_Size": None, "Latitude": 1.0, "Longitude": 1.0},
]


def test_select_locations_filters_sorts_and_limits():
    locs = weather.select_locations(PORTS, {"Large"}, 10)
    assert [loc["id"] for loc in locs] == ["1", "3"]  # small, missing coords, no size dropped
    assert locs[0] == {"id": "1", "lat": 3.0, "lon": 4.0}
    assert len(weather.select_locations(PORTS, {"Large", "Small"}, 2)) == 2


def test_chunks():
    assert list(weather.chunks([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]


def test_pair_responses_single_object_and_array():
    locs = [{"id": "1", "lat": 1.0, "lon": 2.0}, {"id": "2", "lat": 3.0, "lon": 4.0}]
    paired = weather.pair_responses(locs, [{"x": 1}, {"x": 2}])
    assert [k for k, _ in paired] == ["1", "2"]
    assert paired[1][1]["response"] == {"x": 2}
    assert paired[1][1]["requested"] == {"latitude": 3.0, "longitude": 4.0}
    assert len(weather.pair_responses(locs[:1], {"x": 1})) == 1
    json.dumps(paired)  # payloads must be JSON-serialisable


def test_pair_responses_count_mismatch_raises():
    locs = [{"id": "1", "lat": 1.0, "lon": 2.0}, {"id": "2", "lat": 3.0, "lon": 4.0}]
    with pytest.raises(RuntimeError):
        weather.pair_responses(locs, [{"x": 1}])
