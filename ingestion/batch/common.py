"""Shared helpers for batch loaders: raw reference data -> bronze Delta tables on MinIO.

Every batch bronze table has the same shape (raw, append-only snapshots):

    source       which upstream produced the row
    record_key   natural key of the record within that source
    payload      the record as received, JSON-encoded
    fetched_at   when this snapshot was pulled (identical for all rows of one run)
    ingest_date  partition column, YYYY-MM-DD (UTC)

Each run appends a full snapshot; "latest" is the rows with max(fetched_at).
"""

import json
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Iterable

import httpx
from arro3.core import Array, DataType, Field, Schema, Table
from deltalake import DeltaTable, QueryBuilder, write_deltalake
from dotenv import load_dotenv

log = logging.getLogger("ais.batch")

_TS = DataType.timestamp("us", tz="UTC")

BATCH_SCHEMA = Schema(
    [
        Field("source", DataType.string()),
        Field("record_key", DataType.string()),
        Field("payload", DataType.string()),
        Field("fetched_at", _TS),
        Field("ingest_date", DataType.string()),
    ]
)


def setup() -> None:
    """Load .env files (ingestion/.env, then repo root .env) and configure logging."""
    here = Path(__file__).resolve()
    load_dotenv(here.parent.parent / ".env")
    load_dotenv(here.parent.parent.parent / ".env")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)  # per-request INFO lines are noise


def storage_options() -> dict[str, str]:
    return {
        "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
        "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        # Single writer per table, no DynamoDB lock table.
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def table_uri(table: str) -> str:
    return f"s3://{os.getenv('BRONZE_BUCKET', 'bronze')}/{table}"


def _micros(dt: datetime) -> int:
    delta = dt - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def build_rows(
    source: str, items: Iterable[tuple[str, object]], fetched_at: datetime
) -> list[dict]:
    """(record_key, record) pairs -> bronze rows. Pure; no I/O."""
    date = fetched_at.strftime("%Y-%m-%d")
    return [
        {
            "source": source,
            "record_key": key,
            "payload": json.dumps(record, ensure_ascii=False, separators=(",", ":")),
            "fetched_at": fetched_at,
            "ingest_date": date,
        }
        for key, record in items
    ]


def rows_to_table(rows: list[dict]) -> Table:
    def col(name: str) -> list:
        return [r[name] for r in rows]

    return Table.from_arrays(
        [
            Array(col("source"), DataType.string()),
            Array(col("record_key"), DataType.string()),
            Array(col("payload"), DataType.string()),
            Array([_micros(v) for v in col("fetched_at")], DataType.int64()).cast(_TS),
            Array(col("ingest_date"), DataType.string()),
        ],
        schema=BATCH_SCHEMA,
    )


def write_bronze(table: str, rows: list[dict]) -> None:
    if not rows:
        raise RuntimeError(f"refusing to write an empty snapshot to {table}")
    write_deltalake(
        table_uri(table),
        rows_to_table(rows),
        mode="append",
        partition_by=["ingest_date"],
        storage_options=storage_options(),
    )
    log.info("wrote %d rows to %s", len(rows), table_uri(table))


def read_latest_payloads(table: str) -> list[dict]:
    """Payloads of the most recent snapshot of a batch bronze table."""
    dt = DeltaTable(table_uri(table), storage_options=storage_options())
    result = (
        QueryBuilder()
        .register("t", dt)
        .execute("SELECT payload FROM t WHERE fetched_at = (SELECT max(fetched_at) FROM t)")
        .read_all()
    )
    return [json.loads(p) for p in result.column("payload").to_pylist()]


def get(client: httpx.Client, url: str, params: dict | None = None, retries: int = 4) -> httpx.Response:
    """GET with exponential backoff on network errors, 429 and 5xx."""
    for attempt in range(retries + 1):
        try:
            resp = client.get(url, params=params)
            if resp.status_code == 429 or resp.status_code >= 500:
                raise httpx.HTTPStatusError(
                    f"HTTP {resp.status_code}", request=resp.request, response=resp
                )
            resp.raise_for_status()
            return resp
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            if attempt == retries:
                raise
            delay = 2**attempt
            log.warning("GET %s failed (%s); retry in %ds", url, e, delay)
            time.sleep(delay)
    raise AssertionError("unreachable")


def new_client() -> httpx.Client:
    return httpx.Client(timeout=httpx.Timeout(60.0), follow_redirects=True)
