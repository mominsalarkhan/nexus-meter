"""Alert state in Redis.

Two jobs:
  - dedup:  remember the highest level already fired for a scope this month,
            so a budget sitting at 90% doesn't re-alert every cycle. A new
            alert only fires when severity *escalates* (none->warning->critical).
  - feed:   keep a capped list of recent alerts for the dashboard panel.

Keys:
  alertlevel:{scope_type}:{scope_value}:{YYYY-MM}   "warning" | "critical"
  alerts:recent                                      list (JSON), newest first
"""
import json
from datetime import datetime, timezone

from nexus.spend.counters import get_redis

_LEVEL_RANK = {"none": 0, "warning": 1, "critical": 2}
RECENT_MAX = 50
MONTH_TTL_SECONDS = 40 * 24 * 3600


def _month() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m")


async def already_fired_at_least(scope_type: str, scope_value: str, level: str) -> bool:
    """True if an alert of >= this severity already fired for the scope
    this month (so we don't repeat it)."""
    r = get_redis()
    key = f"alertlevel:{scope_type}:{scope_value}:{_month()}"
    current = await r.get(key)
    return _LEVEL_RANK.get(current or "none", 0) >= _LEVEL_RANK[level]


async def mark_fired(scope_type: str, scope_value: str, level: str) -> None:
    r = get_redis()
    key = f"alertlevel:{scope_type}:{scope_value}:{_month()}"
    await r.set(key, level, ex=MONTH_TTL_SECONDS)


async def push_recent(alert: dict) -> None:
    r = get_redis()
    record = {**alert, "ts": datetime.now(timezone.utc).isoformat()}
    pipe = r.pipeline()
    pipe.lpush("alerts:recent", json.dumps(record))
    pipe.ltrim("alerts:recent", 0, RECENT_MAX - 1)
    await pipe.execute()


async def get_recent(limit: int = 20) -> list[dict]:
    r = get_redis()
    raw = await r.lrange("alerts:recent", 0, limit - 1)
    out = []
    for item in raw:
        try:
            out.append(json.loads(item))
        except json.JSONDecodeError:
            continue
    return out