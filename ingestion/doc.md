# Ingestion

Gets data into the platform: live AIS messages into Kafka, and (planned) reference data into bronze.

## Status

| Component | Path | State |
| --- | --- | --- |
| Producer (AIS websocket -> Kafka) | `producer/main.py` | Implemented, not yet run against a live broker/stream |
| Producer message schema | `producer/schemas.py` | Planned |
| Producer Dockerfile | `producer/Dockerfile` | Planned |
| Consumer (Kafka -> bronze) | `consumer/` | Planned |
| Batch reference data (weather, ports -> bronze) | `batch/weather.py`, `batch/ports.py` | Planned |

## Producer

`producer/main.py` connects to `wss://stream.aisstream.io/v0/stream`, sends a subscription containing the API key, and publishes every message it receives to a Kafka topic.

### Behaviour

- **Payload:** the raw JSON string from aisstream is published unchanged as the Kafka value (bronze stays raw).
- **Key:** `MetaData.MMSI` of the message, so all messages for one vessel go to the same partition and stay ordered. If a message has no MMSI or is not valid JSON, it is published with no key.
- **Stream errors:** if aisstream sends an `{"error": ...}` message (e.g. invalid API key), the producer raises and stops.
- **Reconnect:** on a dropped connection (`ConnectionClosed` or `OSError`) it reconnects with exponential backoff, 1s doubling up to 60s; the backoff resets after a successful connection.
- **Delivery:** idempotent producer, `acks=all`, `lz4` compression, `linger.ms=50`. Failed deliveries are logged. If the local queue is full it polls until space frees up.
- **Shutdown:** SIGINT/SIGTERM stops the stream, then flushes pending messages (15s timeout) and warns if any were not delivered.
- **Logging:** logs a count every 1000 messages.

### Configuration

Read from environment variables, or from `ingestion/.env` (loaded with python-dotenv).

| Variable | Default | Purpose |
| --- | --- | --- |
| `AIS_API_KEY` | required | aisstream.io API key |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Use `kafka:29092` from inside compose |
| `KAFKA_TOPIC` | `ais.raw` | Destination topic |
| `AIS_BOUNDING_BOXES` | whole world | JSON, e.g. `[[[-90,-180],[90,180]]]` |
| `AIS_MESSAGE_TYPES` | all | Comma-separated filter, e.g. `PositionReport,ShipStaticData` |

### Running

Needs the Kafka stack up and topic `ais.raw` created (auto topic creation is off; `kafka-init` in `docker-compose.yml` creates it).

```bash
docker compose up -d kafka kafka-init
uv run python ingestion/producer/main.py
```

### Known gaps

- Invalid or unparseable messages are still published to `ais.raw`; nothing is routed to `ais.dlq` yet.
- The whole-world default subscription is high volume; use a bounding box or message-type filter while developing.
- No tests yet (`tests/unit` for parsing, `tests/integration` for producer -> Kafka).

## Dependencies

`websockets`, `confluent-kafka`, `python-dotenv` (declared in the root `pyproject.toml`).
