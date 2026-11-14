"""Stream AIS messages from aisstream.io and publish them to Kafka.

Config (env vars, or ingestion/.env):
    AIS_API_KEY                aisstream.io API key (required)
    KAFKA_BOOTSTRAP_SERVERS    default "localhost:9092"
    KAFKA_TOPIC                default "ais.raw"
    AIS_BOUNDING_BOXES         JSON, default whole world: [[[-90,-180],[90,180]]]
    AIS_MESSAGE_TYPES          comma-separated filter, e.g. "PositionReport,ShipStaticData"
"""

import asyncio
import json
import logging
import os
import signal
from pathlib import Path

import websockets
from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv

AIS_URL = "wss://stream.aisstream.io/v0/stream"

log = logging.getLogger("ais.producer")


def build_subscription(api_key: str) -> dict:
    sub = {
        "APIKey": api_key,
        "BoundingBoxes": json.loads(
            os.getenv("AIS_BOUNDING_BOXES", "[[[-90, -180], [90, 180]]]")
        ),
    }
    types = [t.strip() for t in os.getenv("AIS_MESSAGE_TYPES", "").split(",") if t.strip()]
    if types:
        sub["FilterMessageTypes"] = types
    return sub


def make_producer() -> Producer:
    return Producer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            "client.id": "ais-producer",
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 50,
        }
    )


def on_delivery(err, msg) -> None:
    if err is not None:
        log.error("delivery failed for key=%s: %s", msg.key(), err)


def publish(producer: Producer, topic: str, raw: str | bytes) -> None:
    payload = raw.encode() if isinstance(raw, str) else raw
    key = None
    try:
        data = json.loads(payload)
        if "error" in data:  # aisstream reports e.g. invalid API key this way
            raise RuntimeError(f"aisstream error: {data['error']}")
        mmsi = data.get("MetaData", {}).get("MMSI")
        if mmsi is not None:
            key = str(mmsi).encode()  # same vessel -> same partition -> ordered
    except json.JSONDecodeError:
        log.warning("non-JSON message, publishing without key")

    while True:
        try:
            producer.produce(topic, value=payload, key=key, on_delivery=on_delivery)
            break
        except BufferError:  # local queue full: let delivery callbacks drain it
            producer.poll(0.5)
    producer.poll(0)


async def stream(producer: Producer, topic: str, api_key: str, stop: asyncio.Event) -> None:
    backoff = 1
    while not stop.is_set():
        try:
            async with websockets.connect(AIS_URL, max_size=None) as ws:
                await ws.send(json.dumps(build_subscription(api_key)))
                log.info("connected to %s, publishing to topic %r", AIS_URL, topic)
                backoff = 1
                count = 0
                while not stop.is_set():
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except TimeoutError:
                        producer.poll(0)
                        continue
                    publish(producer, topic, raw)
                    count += 1
                    if count % 1000 == 0:
                        log.info("published %d messages", count)
        except (websockets.ConnectionClosed, OSError) as e:
            if stop.is_set():
                break
            log.warning("connection lost (%s); reconnecting in %ds", e, backoff)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff)
            except TimeoutError:
                pass
            backoff = min(backoff * 2, 60)


async def main() -> None:
    load_dotenv(Path(__file__).resolve().parent.parent / ".env")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    api_key = os.getenv("AIS_API_KEY")
    if not api_key:
        raise SystemExit("AIS_API_KEY is not set")
    topic = os.getenv("KAFKA_TOPIC", "ais.raw")

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows event loop
            signal.signal(sig, lambda *_: loop.call_soon_threadsafe(stop.set))

    producer = make_producer()
    try:
        await stream(producer, topic, api_key, stop)
    finally:
        log.info("flushing producer...")
        remaining = producer.flush(15)
        if remaining:
            log.warning("%d messages were not delivered", remaining)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KafkaException as e:
        raise SystemExit(f"Kafka error: {e}")
