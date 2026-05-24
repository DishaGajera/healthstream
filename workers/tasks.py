from workers.celery_app import celery_app
from core.database import AsyncSessionLocal
from core.models import Transaction, TransactionStatus
from sqlalchemy import select
from datetime import datetime, timezone
import asyncio
import json

def run_async(coro):
    """Helper to run async code inside Celery (which is sync)."""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()

async def _update_transaction(transaction_id: str, status: str, result: dict):
    async with AsyncSessionLocal() as db:
        res = await db.execute(
            select(Transaction).where(Transaction.id == transaction_id)
        )
        transaction = res.scalar_one_or_none()
        if transaction:
            transaction.status = status
            transaction.result = json.dumps(result)
            transaction.updated_at = datetime.now(timezone.utc)
            await db.commit()

@celery_app.task(name="workers.tasks.process_claim", queue="claims")
def process_claim(transaction_id: str, payload: dict):
    print(f"⚙️  Processing claim {transaction_id}")

    # Update status to processing
    run_async(_update_transaction(transaction_id, TransactionStatus.PROCESSING, {}))

    # Simulate claim processing logic
    result = {
        "approved": True,
        "approved_amount": payload.get("amount", 0),
        "claim_number": f"CLM-{transaction_id[:8].upper()}",
        "processed_at": datetime.now(timezone.utc).isoformat()
    }

    # Update status to completed
    run_async(_update_transaction(transaction_id, TransactionStatus.COMPLETED, result))
    print(f"✅ Claim {transaction_id} completed")
    return result

@celery_app.task(name="workers.tasks.process_eligibility", queue="eligibility")
def process_eligibility(transaction_id: str, payload: dict):
    print(f"⚙️  Processing eligibility {transaction_id}")

    run_async(_update_transaction(transaction_id, TransactionStatus.PROCESSING, {}))

    result = {
        "eligible": True,
        "coverage_type": "PPO",
        "deductible_met": False,
        "processed_at": datetime.now(timezone.utc).isoformat()
    }

    run_async(_update_transaction(transaction_id, TransactionStatus.COMPLETED, result))
    print(f"✅ Eligibility {transaction_id} completed")
    return result

@celery_app.task(name="workers.tasks.process_prior_auth", queue="prior_auth")
def process_prior_auth(transaction_id: str, payload: dict):
    print(f"⚙️  Processing prior auth {transaction_id}")

    run_async(_update_transaction(transaction_id, TransactionStatus.PROCESSING, {}))

    result = {
        "authorized": True,
        "auth_number": f"PA-{transaction_id[:8].upper()}",
        "valid_until": "2025-12-31",
        "processed_at": datetime.now(timezone.utc).isoformat()
    }

    run_async(_update_transaction(transaction_id, TransactionStatus.COMPLETED, result))
    print(f"✅ Prior auth {transaction_id} completed")
    return result