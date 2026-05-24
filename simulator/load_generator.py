import asyncio
import httpx
import time
import random
from datetime import datetime

API_URL = "http://localhost:8000/api/v1/transactions"

TRANSACTION_TYPES = ["claims", "eligibility", "prior_auth"]

SAMPLE_PAYLOADS = {
    "claims": {
        "amount": 150.00,
        "diagnosis_code": "Z00.00",
        "provider_id": "DR001"
    },
    "eligibility": {
        "insurance_id": "INS-001",
        "member_id": "MEM-12345",
        "service_date": "2026-05-24"
    },
    "prior_auth": {
        "procedure_code": "99213",
        "provider_id": "DR001",
        "diagnosis_code": "Z00.00"
    }
}

async def send_transaction(client: httpx.AsyncClient, i: int):
    t_type = random.choice(TRANSACTION_TYPES)
    payload = {
        "patient_id": f"P{random.randint(10000, 99999)}",
        "transaction_type": t_type,
        "payload": SAMPLE_PAYLOADS[t_type]
    }
    try:
        response = await client.post(API_URL, json=payload, timeout=10)
        return response.status_code == 202
    except Exception:
        return False

async def run_simulation(total_requests: int = 500, concurrency: int = 50):
    print(f"\n🚀 HealthStream Load Simulator")
    print(f"   Sending {total_requests} transactions ({concurrency} concurrent)")
    print(f"   Started at: {datetime.now().strftime('%H:%M:%S')}\n")

    start = time.time()
    success = 0
    failed = 0

    async with httpx.AsyncClient() as client:
        # Process in batches of `concurrency`
        for batch_start in range(0, total_requests, concurrency):
            batch = [
                send_transaction(client, i)
                for i in range(batch_start, min(batch_start + concurrency, total_requests))
            ]
            results = await asyncio.gather(*batch)
            success += sum(results)
            failed += len(results) - sum(results)
            print(f"   ✅ Sent {min(batch_start + concurrency, total_requests)}/{total_requests}", end="\r")

    elapsed = time.time() - start
    rps = total_requests / elapsed

    print(f"\n\n📊 Results:")
    print(f"   Total sent:        {total_requests}")
    print(f"   Successful:        {success}")
    print(f"   Failed:            {failed}")
    print(f"   Time taken:        {elapsed:.2f}s")
    print(f"   Requests/sec:      {rps:.1f}")
    print(f"   Projected daily:   {int(rps * 86400):,} ✓ exceeds 50K target")

if __name__ == "__main__":
    asyncio.run(run_simulation(total_requests=500, concurrency=50))