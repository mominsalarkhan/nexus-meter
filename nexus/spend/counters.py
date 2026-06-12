"""Real-time spend counters + rate limiting (Redis).

Same architecture as the distributed rate-limiting service this maps from:
Redis is the hot path, Postgres is the system of record.

Keys:
  spend:{scope_type}:{scope_value}:{YYYY-MM}   float USD, expires after ~40 days
  rl:{key_id}:{epoch_minute}                   int, expires after 120s

Budget checks read the counter that the previous call incremented, so
enforcement lags one request behind actual spend — acceptable for monthly
budgets, and it keeps the hot path to two cheap Redis ops.
"""
import time
from datetime import datetime, timezone

import redis.asyncio as aioredis

from nexus.config import get_settings

settings = get_settings()
_redis: aioredis.Redis | None = None

RATE_LIMIT_PER_MINUTE = 300  # per nexus key; make per-key configurable post-MVP
MONTH_TTL_SECONDS = 40 * 24 * 3600


def get_redis() -> aioredis.Redis:
    global _redis
    if _redis is None:
        _redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    return _redis


def _month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


async def check_rate_limit(key_id: str, limit: int = RATE_LIMIT_PER_MINUTE) -> bool:
    """Fixed-window per-minute limiter. True = allowed."""
    r = get_redis()
    bucket = f"rl:{key_id}:{int(time.time() // 60)}"
    pipe = r.pipeline()
    pipe.incr(bucket)
    pipe.expire(bucket, 120)
    count, _ = await pipe.execute()
    return int(count) <= limit


async def record_spend(scopes: list[tuple[str, str]], cost_usd: float) -> None:
    """Increment monthly spend counters for every scope this call belongs to:
    [('user', uid), ('team', team), ('department', dept)]."""
    if cost_usd <= 0:
        return
    r = get_redis()
    month = _month()
    pipe = r.pipeline()
    for scope_type, scope_value in scopes:
        key = f"spend:{scope_type}:{scope_value}:{month}"
        pipe.incrbyfloat(key, cost_usd)
        pipe.expire(key, MONTH_TTL_SECONDS)
    await pipe.execute()


async def get_spend(scope_type: str, scope_value: str) -> float:
    r = get_redis()
    value = await r.get(f"spend:{scope_type}:{scope_value}:{_month()}")
    return float(value) if value else 0.0


async def check_budgets(budgets: list, scopes: dict[str, str]) -> tuple[bool, str | None]:
    """Check active budgets against live Redis counters.
    Returns (allowed, violation_message). Soft budgets never block."""
    for budget in budgets:
        scope_value = scopes.get(budget.scope_type)
        if scope_value != budget.scope_value:
            continue
        current = await get_spend(budget.scope_type, budget.scope_value)
        if current >= budget.monthly_limit_usd:
            message = (
                f"{budget.scope_type} '{budget.scope_value}' is over its monthly "
                f"budget (${current:,.2f} of ${budget.monthly_limit_usd:,.2f})"
            )
            if budget.hard_block:
                return False, message
            return True, message  # soft: allow but surface the warning
    return True, None