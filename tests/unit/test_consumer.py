import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "ingestion" / "consumer"))

from main import BRONZE_SCHEMA, build_record, is_valid_json, records_to_table  # noqa: E402

NOW = datetime(2026, 11, 14, 10, 30, tzinfo=UTC)


def test_is_valid_json():
    assert is_valid_json(b'{"MessageType": "PositionReport"}')
    assert not is_valid_json(b"not json")
    assert not is_valid_json(b"\xff\xfe")
    assert not is_valid_json(b"")


def test_build_record_maps_kafka_fields():
    rec = build_record("ais.raw", 3, 42, 1_700_000_000_000, b"123456789", b'{"a": 1}', NOW)
    assert rec["kafka_topic"] == "ais.raw"
    assert rec["kafka_partition"] == 3
    assert rec["kafka_offset"] == 42
    assert rec["kafka_key"] == "123456789"
    assert rec["payload"] == '{"a": 1}'  # stored exactly as received
    assert rec["kafka_timestamp"] == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    assert rec["ingest_date"] == "2026-11-14"


def test_build_record_null_key():
    assert build_record("t", 0, 0, 0, None, b"{}", NOW)["kafka_key"] is None


def test_records_to_table_matches_schema():
    table = records_to_table([build_record("t", 0, 1, 0, b"k", b"{}", NOW)])
    assert table.schema.names == BRONZE_SCHEMA.names
    assert table.num_rows == 1

