"""Publishes usage events to Kafka, so other systems can react to them live.

Off unless KAFKA_BOOTSTRAP is set. Events are keyed by user_id, which keeps
each user's events in one partition and therefore in order.

Delivery is at least once: the event writer resends a batch that failed, and
part of it may already have arrived. Every event has a unique id, so a
consumer that needs exact counts can remove repeats.
"""
import asyncio
import json

from aiokafka import AIOKafkaProducer

from nexus.config import get_settings

settings = get_settings()
_producer: AIOKafkaProducer | None = None

FIELDS = ("id", "user_id", "team", "department", "provider", "model",
          "input_tokens", "output_tokens", "cost_usd", "latency_ms",
          "status_code", "policy_action")


def encode(event: dict) -> tuple[bytes, bytes]:
    """Kafka key and value for one event. Never includes prompt text."""
    body = {name: event.get(name) for name in FIELDS}
    body["ts_ms"] = int(event["ts"].timestamp() * 1000)  # Flink's event time
    return event["user_id"].encode(), json.dumps(body).encode()


async def _get_producer() -> AIOKafkaProducer:
    global _producer
    if _producer is None:
        producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap,
            acks="all", enable_idempotence=True, linger_ms=20)
        try:
            await producer.start()
        except BaseException:
            await producer.stop()
            raise
        _producer = producer
    return _producer


async def publish(events: list[dict]) -> None:
    """Send a batch and wait until Kafka has all of it. Failures raise."""
    producer = await _get_producer()
    sent = []
    for event in events:
        key, value = encode(event)
        sent.append(await producer.send(settings.kafka_topic, value=value, key=key))
    results = await asyncio.gather(*sent, return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result


async def close() -> None:
    global _producer
    if _producer is not None:
        producer, _producer = _producer, None
        await producer.stop()
