"""NEXUS Meter — application entrypoint.

Run locally:   uvicorn nexus.main:app --reload --port 8080
Run via stack: docker compose up
"""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from nexus.api.admin import router as admin_router
from nexus.config import get_settings
from nexus.db.database import init_db
from nexus.proxy.router import router as proxy_router

logging.basicConfig(level=logging.INFO)
settings = get_settings()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    yield


app = FastAPI(
    title="NEXUS Meter",
    description="The intelligent proxy layer: identity-resolved, policy-enforced, "
                "fully-metered AI traffic for the enterprise.",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(proxy_router)
app.include_router(admin_router)


@app.get("/health")
async def health():
    return {"status": "ok", "service": "nexus-meter", "env": settings.environment}
