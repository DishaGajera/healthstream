from pydantic import BaseModel
from typing import Optional, Dict, Any
from datetime import datetime

class TransactionRequest(BaseModel):
    patient_id: str
    transaction_type: str   # claims / eligibility / prior_auth
    payload: Dict[str, Any]

class TransactionResponse(BaseModel):
    transaction_id: str
    status: str
    message: str

class TransactionStatus(BaseModel):
    transaction_id: str
    status: str
    result: Optional[str] = None
    created_at: datetime
    updated_at: datetime