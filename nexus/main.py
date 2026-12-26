"""NEXUS Meter — application entrypoint.

Run locally:   uvicorn nexus.main:app --reload --port 8080
Run via stack: docker compose up   (Alembic migrations apply on startup)
"""
import asyncio
import logging
import pathlib
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import FileResponse

from nexus.alerts.monitor import run_monitor
from nexus.analytics import clickhouse
from nexus.api.admin import router as admin_router
from nexus.config import get_settings
from nexus.proxy import upstream
from nexus.proxy.event_writer import writer
from nexus.proxy.router import router as proxy_router
from nexus.streaming import kafka

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("nexus.main")
settings = get_settings()

STATIC_DIR = pathlib.Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Best-effort: the proxy must start even if the analytics store is down.
    try:
        await asyncio.to_thread(clickhouse.init_schema)
    except Exception:
        logger.warning("clickhouse unavailable at startup; "
                       "analytics will fall back to postgres", exc_info=True)
    writer.start()
    monitor = asyncio.create_task(run_monitor())
    try:
        yield
    finally:
        monitor.cancel()
        try:
            await monitor
        except asyncio.CancelledError:
            pass
        await upstream.close()
        await writer.stop()  # save queued usage events before exiting
        await kafka.close()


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


@app.get("/")
@app.get("/dashboard")
async def dashboard():
    """The engineering control panel (static React, talks to /admin/*)."""
    return FileResponse(STATIC_DIR / "dashboard.html")


@app.get("/finance")
async def finance():
    """The CFO / finance view — cost vs. return, exportable to PDF."""
    return FileResponse(STATIC_DIR / "finance.html")