"""Consume raw AIS messages from Kafka and append them to the bronze Delta table.

Bronze is raw and immutable: the payload is stored exactly as received, plus Kafka
provenance (topic/partition/offset/timestamp/key) and an ingestion timestamp.
Messages that are not valid JSON are routed to the DLQ topic instead.

Delivery is at-least-once: offsets are committed only after the Delta write succeeds,
so a crash between write and commit can duplicate rows (dedupe on
kafka_topic/kafka_partition/kafka_offset downstream).

Config (env vars, or .env at the repo root / ingestion/):
    KAFKA_BOOTSTRAP_SERVERS   default "localhost:9092"
    KAFKA_TOPIC               default "ais.raw"
    KAFKA_DLQ_TOPIC           default "ais.dlq"
    KAFKA_GROUP_ID            default "ais-bronze-consumer"
    BRONZE_TABLE_URI          default "s3://bronze/ais_raw"
    S3_ENDPOINT               default "http://localhost:9000" (MinIO)
    MINIO_ROOT_USER / MINIO_ROOT_PASSWORD   S3 credentials (required)
    BATCH_SIZE                default 5000 messages per write
    FLUSH_INTERVAL_SECONDS    default 30 (write a partial batch after this long)
"""

import json
import logging
import os
import signal
import time
from datetime import UTC, datetime
from pathlib import Path

from arro3.core import Array, DataType, Field, Schema, Table
from confluent_kafka import Consumer, KafkaException, Message, Producer, TopicPartition
from deltalake import write_deltalake
from dotenv import load_dotenv

log = logging.getLogger("ais.consumer")

_TS = DataType.timestamp("us", tz="UTC")

# Column order matters: records_to_table builds arrays in this order.
BRONZE_SCHEMA = Schema(
    [
        Field("kafka_topic", DataType.string()),
        Field("kafka_partition", DataType.int32()),
        Field("kafka_offset", DataType.int64()),
        Field("kafka_timestamp", _TS),
        Field("kafka_key", DataType.string()),
        Field("payload", DataType.string()),
        Field("ingested_at", _TS),
        Field("ingest_date", DataType.string()),  # partition column, YYYY-MM-DD (UTC)
    ]
)


def is_valid_json(value: bytes) -> bool:
    try:
        json.loads(value)
    except (ValueError, UnicodeDecodeError):
        return False
    return True


def build_record(
    topic: str,
    partition: int,
    offset: int,
    timestamp_ms: int,
    key: bytes | None,
    value: bytes,
    ingested_at: datetime,
) -> dict:
    """Map one Kafka message to a bronze row (pure; no I/O)."""
    return {
        "kafka_topic": topic,
        "kafka_partition": partition,
        "kafka_offset": offset,
        "kafka_timestamp": datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC),
        "kafka_key": key.decode("utf-8", errors="replace") if key is not None else None,
        "payload": value.decode("utf-8"),
        "ingested_at": ingested_at,
        "ingest_date": ingested_at.strftime("%Y-%m-%d"),
    }


def _micros(dt: datetime) -> int:
    delta = dt - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def records_to_table(records: list[dict]) -> Table:
    """Build an Arrow table with arro3 (no pyarrow needed by deltalake 1.x)."""

    def col(name: str) -> list:
        return [r[name] for r in records]

    def ts(name: str) -> Array:
        return Array([_micros(v) for v in col(name)], DataType.int64()).cast(_TS)

    return Table.from_arrays(
        [
            Array(col("kafka_topic"), DataType.string()),
            Array(col("kafka_partition"), DataType.int32()),
            Array(col("kafka_offset"), DataType.int64()),
            ts("kafka_timestamp"),
            Array(col("kafka_key"), DataType.string()),
            Array(col("payload"), DataType.string()),
            ts("ingested_at"),
            Array(col("ingest_date"), DataType.string()),
        ],
        schema=BRONZE_SCHEMA,
    )


class BronzeWriter:
    def __init__(self, table_uri: str, storage_options: dict[str, str]):
        self.table_uri = table_uri
        self.storage_options = storage_options

    def write(self, records: list[dict]) -> None:
        write_deltalake(
            self.table_uri,
            records_to_table(records),
            mode="append",
            partition_by=["ingest_date"],
            storage_options=self.storage_options,
        )


class BronzeConsumer:
    def __init__(self) -> None:
        self.topic = os.getenv("KAFKA_TOPIC", "ais.raw")
        self.dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "ais.dlq")
        self.batch_size = int(os.getenv("BATCH_SIZE", "5000"))
        self.flush_interval = float(os.getenv("FLUSH_INTERVAL_SECONDS", "30"))
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

        self.writer = BronzeWriter(
            os.getenv("BRONZE_TABLE_URI", "s3://bronze/ais_raw"),
            {
                "AWS_ENDPOINT_URL": os.getenv("S3_ENDPOINT", "http://localhost:9000"),
                "AWS_ACCESS_KEY_ID": os.environ["MINIO_ROOT_USER"],
                "AWS_SECRET_ACCESS_KEY": os.environ["MINIO_ROOT_PASSWORD"],
                "AWS_REGION": "us-east-1",
                "AWS_ALLOW_HTTP": "true",
                # Single writer, no DynamoDB lock table.
                "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
            },
        )
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": os.getenv("KAFKA_GROUP_ID", "ais-bronze-consumer"),
                "client.id": "ais-bronze-consumer",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
        self.dlq = Producer({"bootstrap.servers": bootstrap, "client.id": "ais-bronze-dlq"})

        self.records: list[dict] = []
        self.offsets: dict[tuple[str, int], int] = {}  # (topic, partition) -> next offset
        self.last_flush = time.monotonic()
        self.running = True

    def stop(self, *_) -> None:
        self.running = False

    def handle(self, msg: Message) -> None:
        value = msg.value() or b""
        if not is_valid_json(value):
            self.send_to_dlq(msg, value)
        else:
            self.records.append(
                build_record(
                    msg.topic(),
                    msg.partition(),
                    msg.offset(),
                    msg.timestamp()[1],
                    msg.key(),
                    value,
                    datetime.now(UTC),
                )
            )
        # Track the offset for both valid and DLQ'd messages so neither is re-read.
        self.offsets[(msg.topic(), msg.partition())] = msg.offset() + 1

    def send_to_dlq(self, msg: Message, value: bytes) -> None:
        log.warning(
            "invalid JSON at %s[%d]@%d -> %s",
            msg.topic(), msg.partition(), msg.offset(), self.dlq_topic,
        )
        self.dlq.produce(
            self.dlq_topic,
            value=value,
            key=msg.key(),
            headers={
                "error": b"invalid_json",
                "source_topic": msg.topic().encode(),
                "source_partition": str(msg.partition()).encode(),
                "source_offset": str(msg.offset()).encode(),
            },
        )
        self.dlq.poll(0)

    def flush(self, *_) -> None:
        """Write the pending batch, then commit offsets. Also used as the revoke hook."""
        if self.offsets:
            if self.records:
                self.writer.write(self.records)
                log.info("wrote %d rows to %s", len(self.records), self.writer.table_uri)
            remaining = self.dlq.flush(10)
            if remaining:
                raise RuntimeError(f"{remaining} DLQ messages not delivered")
            self.consumer.commit(
                offsets=[TopicPartition(t, p, o) for (t, p), o in self.offsets.items()],
                asynchronous=False,
            )
        self.records.clear()
        self.offsets.clear()
        self.last_flush = time.monotonic()

    def run(self) -> None:
        self.consumer.subscribe([self.topic], on_revoke=lambda c, parts: self.flush())
        log.info("consuming %r -> %s", self.topic, self.writer.table_uri)
        try:
            while self.running:
                msg = self.consumer.poll(1.0)
                if msg is not None:
                    if msg.error():
                        raise KafkaException(msg.error())
                    self.handle(msg)
                due = time.monotonic() - self.last_flush >= self.flush_interval
                if len(self.offsets) and (len(self.records) >= self.batch_size or due):
                    self.flush()
                elif due:
                    self.last_flush = time.monotonic()
        finally:
            log.info("shutting down, flushing pending batch")
            try:
                self.flush()
            finally:
                self.consumer.close()


def main() -> None:
    here = Path(__file__).resolve()
    load_dotenv(here.parent.parent / ".env")  # ingestion/.env
    load_dotenv(here.parent.parent.parent / ".env")  # repo root .env
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    bronze = BronzeConsumer()
    signal.signal(signal.SIGINT, bronze.stop)
    signal.signal(signal.SIGTERM, bronze.stop)
    bronze.run()


if __name__ == "__main__":
    main()
