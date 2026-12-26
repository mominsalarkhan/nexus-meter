"""Budget monitor — the background loop.

Every ALERT_INTERVAL seconds it loads active budgets, compares each against
its live Redis spend counter, and fires an alert when spend crosses the
warning (80%) or critical (100%) line — but only when severity escalates,
so you get one ping per threshold, not one per minute.

Started as an asyncio task from the app lifespan; cancelled on shutdown.
"""
import asyncio
import logging

from sqlalchemy import select

from nexus.alerts import state
from nexus.alerts.channels import dispatch
from nexus.config import get_settings
from nexus.db.database import SessionLocal
from nexus.db.models import Budget
from nexus.spend.counters import get_redis, get_spend

logger = logging.getLogger("nexus.monitor")
settings = get_settings()


def _level_for(ratio: float) -> str | None:
    if ratio >= settings.alert_critical_ratio:
        return "critical"
    if ratio >= settings.alert_warn_ratio:
        return "warning"
    return None


async def check_once() -> int:
    """One pass over all active budgets. Returns how many alerts fired."""
    fired = 0
    async with SessionLocal() as session:
        budgets = (await session.execute(
            select(Budget).where(Budget.active.is_(True))
        )).scalars().all()

    for budget in budgets:
        spend = await get_spend(budget.scope_type, budget.scope_value)
        if budget.monthly_limit_usd <= 0:
            continue
        ratio = spend / budget.monthly_limit_usd
        level = _level_for(ratio)
        if level is None:
            continue
        # Only fire if this severity hasn't already gone out this month.
        if await state.already_fired_at_least(
            budget.scope_type, budget.scope_value, level
        ):
            continue

        alert = {
            "level": level,
            "scope_type": budget.scope_type,
            "scope_value": budget.scope_value,
            "spend": round(spend, 2),
            "limit": budget.monthly_limit_usd,
            "pct": round(ratio * 100, 1),
            "hard_block": budget.hard_block,
        }
        await dispatch(alert)
        await state.push_recent(alert)
        await state.mark_fired(budget.scope_type, budget.scope_value, level)
        fired += 1

    return fired


async def run_monitor() -> None:
    """Long-running loop. Survives transient errors (e.g. Redis blips)."""
    logger.info("budget monitor started (every %ss, warn %.0f%%, critical %.0f%%)",
                settings.alert_interval_seconds,
                settings.alert_warn_ratio * 100,
                settings.alert_critical_ratio * 100)
    # With several workers, only one should send each round of alerts.
    lock_seconds = max(1, settings.alert_interval_seconds - 1)
    while True:
        try:
            if await get_redis().set("alerts:lock", "1", nx=True, ex=lock_seconds):
                await check_once()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("budget monitor pass failed", exc_info=True)
        await asyncio.sleep(settings.alert_interval_seconds)