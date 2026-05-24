from aiokafka import AIOKafkaConsumer
from core.config import settings
from workers.tasks import process_claim, process_eligibility, process_prior_auth
import json
import asyncio

TOPIC_TASK_MAP = {
    "healthcare.claims": process_claim,
    "healthcare.eligibility": process_eligibility,
    "healthcare.prior_auth": process_prior_auth,
}

async def start_consumer():
    consumer = AIOKafkaConsumer(
        "healthcare.claims",
        "healthcare.eligibility",
        "healthcare.prior_auth",
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False        # manual commits — no silent message loss
    )

    await consumer.start()
    print("🎧 Kafka consumer started — listening for transactions...")

    try:
        async for message in consumer:
            topic = message.topic
            data = json.loads(message.value.decode("utf-8"))

            transaction_id = data["transaction_id"]
            payload = data["payload"]

            print(f"📥 Received from {topic}: {transaction_id}")

            # Hand off to the right Celery task
            task_fn = TOPIC_TASK_MAP.get(topic)
            if task_fn:
                task_fn.delay(transaction_id, payload)  # .delay() = async Celery call
                print(f"📬 Dispatched to Celery: {transaction_id}")

            # Manually commit offset — only after successful dispatch
            await consumer.commit()

    finally:
        await consumer.stop()

if __name__ == "__main__":
    asyncio.run(start_consumer())