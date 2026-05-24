from aiokafka import AIOKafkaProducer
import json
import asyncio
from core.config import settings

# Topic names — one per transaction type
TOPICS = {
    "claims": "healthcare.claims",
    "eligibility": "healthcare.eligibility",
    "prior_auth": "healthcare.prior_auth"
}

_producer = None

async def get_producer() -> AIOKafkaProducer:
    """Returns a singleton producer — creates it once, reuses it."""
    global _producer
    if _producer is None:
        _producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None
        )
        await _producer.start()
    return _producer

async def publish_transaction(transaction_id: str, transaction_type: str, payload: dict):
    """Publishes a transaction message to the correct Kafka topic."""
    producer = await get_producer()

    topic = TOPICS.get(transaction_type, "healthcare.claims")

    message = {
        "transaction_id": transaction_id,
        "transaction_type": transaction_type,
        "payload": payload
    }

    await producer.send_and_wait(
        topic=topic,
        key=transaction_id,
        value=message
    )
    print(f"📨 Published {transaction_id} to topic: {topic}")

async def close_producer():
    """Clean shutdown."""
    global _producer
    if _producer:
        await _producer.stop()
        _producer = None