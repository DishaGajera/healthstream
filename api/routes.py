from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
import uuid, json

from core.database import get_db
from core.models import Transaction, TransactionStatus
from api.schemas import TransactionRequest, TransactionResponse
from api.schemas import TransactionStatus as TransactionStatusSchema
from kafka.producer import publish_transaction

router = APIRouter()

@router.post("/transactions", response_model=TransactionResponse, status_code=202)
async def submit_transaction(request: TransactionRequest, db: AsyncSession = Depends(get_db)):
    # 1. Generate unique ID
    transaction_id = str(uuid.uuid4())

    # 2. Save to DB immediately with status=queued
    transaction = Transaction(
        id=transaction_id,
        type=request.transaction_type,
        status=TransactionStatus.QUEUED,
        payload=json.dumps(request.payload)
    )
    db.add(transaction)
    await db.commit()

    # 3. Publish to Kafka (non-blocking)
    await publish_transaction(transaction_id, request.transaction_type, request.payload)

    # 4. Return 202 immediately — don't wait for processing
    return TransactionResponse(
        transaction_id=transaction_id,
        status="queued",
        message="Transaction accepted and queued for processing"
    )

@router.get("/transactions/{transaction_id}", response_model=TransactionStatusSchema)
async def get_transaction_status(transaction_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(Transaction).where(Transaction.id == transaction_id)
    )
    transaction = result.scalar_one_or_none()

    if not transaction:
        raise HTTPException(status_code=404, detail="Transaction not found")

    return TransactionStatusSchema(
        transaction_id=transaction.id,
        status=transaction.status,
        result=transaction.result,
        created_at=transaction.created_at,
        updated_at=transaction.updated_at
    )