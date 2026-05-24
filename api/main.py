from fastapi import FastAPI
from contextlib import asynccontextmanager
from core.database import init_db
from api.routes import router

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Runs on startup
    await init_db()
    print("✅ Database ready")
    yield
    # Runs on shutdown
    print("👋 Shutting down")

app = FastAPI(
    title="HealthStream",
    description="Async healthcare transaction processing",
    lifespan=lifespan
)

app.include_router(router, prefix="/api/v1")

@app.get("/health")
async def health():
    return {"status": "ok", "service": "HealthStream"}