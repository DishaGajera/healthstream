from celery import Celery
from core.config import settings

celery_app = Celery(
    "healthstream",
    broker=settings.CELERY_BROKER_URL,
    backend=settings.CELERY_RESULT_BACKEND,
    include=["workers.tasks"]
)

celery_app.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    worker_concurrency=10,          # 10 tasks running in parallel
    worker_prefetch_multiplier=1,   # grab one task at a time per worker
    task_acks_late=True,            # only mark task done AFTER it completes
    task_routes={
        "workers.tasks.process_claim": {"queue": "claims"},
        "workers.tasks.process_eligibility": {"queue": "eligibility"},
        "workers.tasks.process_prior_auth": {"queue": "prior_auth"},
    }
)