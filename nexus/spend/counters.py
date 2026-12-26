"""Real-time spend counters + rate limiting (Redis).

Same architecture as the distributed rate-limiting service this maps from:
Redis is the hot path, Postgres is the system of record.

Keys:
  spend:{scope_type}:{scope_value}:{YYYY-MM}   float USD, expires after ~40 days
  rl:{key_id}:{epoch_minute}                   int, expires after 120s

Counters are updated in batches (see proxy/event_writer.py), so budget
enforcement lags actual spend by a fraction of a second. That is fine for
monthly budgets and keeps the hot path cheap.
"""
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis

from nexus.config import get_settings

settings = get_settings()
_redis: aioredis.Redis | None = None

MONTH_TTL_SECONDS = 40 * 24 * 3600


def get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis


def _month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


async def bump_config_version() -> None:
    await get_redis().incr("nexus:config-version")


async def hot_path(
    key_id: str, scopes: list[tuple[str, str]]
) -> tuple[int, str, dict[tuple[str, str], float]]:
    """Everything the proxy needs from Redis for one call, in one round trip.
    Returns (calls this minute, config version, month-to-date spend per scope)."""
    bucket = f"rl:{key_id}:{int(time.time() // 60)}"
    month = _month()
    pipe = get_redis().pipeline(transaction=False)
    pipe.incr(bucket)
    pipe.expire(bucket, 120)
    pipe.get("nexus:config-version")
    for scope_type, scope_value in scopes:
        pipe.get(f"spend:{scope_type}:{scope_value}:{month}")
    count, _, version, *spends = await pipe.execute()
    return int(count), version or "0", {
        scope: float(value or 0) for scope, value in zip(scopes, spends)}


async def record_spend_totals(totals: dict[tuple[str, str], float]) -> None:
    """Add one batch of spend, already summed per scope."""
    r = get_redis()
    month = _month()
    pipe = r.pipeline()
    for (scope_type, scope_value), cost in totals.items():
        key = f"spend:{scope_type}:{scope_value}:{month}"
        pipe.incrbyfloat(key, cost)
        pipe.expire(key, MONTH_TTL_SECONDS)
    await pipe.execute()


async def get_spend(scope_type: str, scope_value: str) -> float:
    r = get_redis()
    value = await r.get(f"spend:{scope_type}:{scope_value}:{_month()}")
    return float(value) if value else 0.0


def check_budgets(
    budgets: list, spend: dict[tuple[str, str], float]
) -> tuple[bool, str | None]:
    """Check budgets against current spend. `spend` only has the caller's own
    scopes, so other budgets are skipped.
    Returns (allowed, message). Soft budgets never block."""
    warning = None
    for budget in budgets:
        current = spend.get((budget.scope_type, budget.scope_value))
        if current is None or current < budget.monthly_limit_usd:
            continue
        message = (
            f"{budget.scope_type} '{budget.scope_value}' is over its monthly "
            f"budget (${current:,.2f} of ${budget.monthly_limit_usd:,.2f})"
        )
        if budget.hard_block:
            return False, message
        warning = warning or message  # soft: allow, but keep looking for a hard one
    return True, warning
