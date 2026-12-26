"""Shadow-AI detection — origin anomaly tracking.

What this catches (everything NEXUS can observe at the proxy):
  - A NEXUS key used from a source IP it has never been seen from before,
    once a baseline of known origins exists. Signals possible key leakage,
    credential sharing, or use from an unsanctioned location/automation.
  - Breadth: how many distinct origins a single key spans (sharing signal).

What this CANNOT catch, by construction: traffic that never reaches the
proxy at all — e.g. an employee calling api.anthropic.com directly with a
personal key. That is true "shadow AI" but it is invisible at this layer;
catching it requires network egress controls at deploy time (allowlist the
proxy as the only route to provider domains). The dashboard says so plainly
rather than implying coverage we don't have.

Storage (Redis):
  origins:{key_id}                set of source IPs ever seen (capped)
  shadow:flags                    capped list (JSON) of anomalous calls

Baseline rule: the first BASELINE_MIN distinct origins for a key are learned
silently. After that, a previously-unseen origin is flagged. This avoids
flagging every call when a key is brand new.
"""
import json
import time
from datetime import datetime, timezone

from nexus.spend.counters import get_redis

BASELINE_MIN = 1          # origins learned before flagging kicks in
ORIGINS_CAP = 200         # safety cap on tracked origins per key
FLAGS_MAX = 100           # recent flags retained for the dashboard
ORIGIN_TTL_SECONDS = 90 * 24 * 3600

# Origins checked recently, so repeat calls skip Redis: (key_id, ip) -> expiry
_recent: dict[tuple[str, str], float] = {}
RECENT_SECONDS = 300
RECENT_MAX = 50_000


def client_ip(headers: dict, fallback: str | None) -> str:
    """Best source IP: first hop of X-Forwarded-For if present (proxy/LB in
    front), else the direct socket peer."""
    xff = headers.get("x-forwarded-for")
    if xff:
        return xff.split(",")[0].strip()
    return fallback or "unknown"


async def observe(key_id: str, ip: str) -> dict | None:
    """Record this (key, ip). Returns a flag dict if the origin is new and a
    baseline already exists, else None. Never raises into the hot path —
    callers run it under a try/except anyway."""
    if not ip or ip == "unknown":
        return None
    if _recent.get((key_id, ip), 0) > time.monotonic():
        return None
    r = get_redis()
    origins_key = f"origins:{key_id}"

    known = await r.sismember(origins_key, ip)
    count = await r.scard(origins_key)

    # Always learn the origin (bounded).
    if count < ORIGINS_CAP:
        pipe = r.pipeline()
        pipe.sadd(origins_key, ip)
        pipe.expire(origins_key, ORIGIN_TTL_SECONDS)
        await pipe.execute()

    if len(_recent) >= RECENT_MAX:
        _recent.clear()
    _recent[(key_id, ip)] = time.monotonic() + RECENT_SECONDS

    if known or count < BASELINE_MIN:
        return None  # already-known origin, or still establishing baseline

    return {
        "key_id": key_id,
        "ip": ip,
        "known_origins": count,
        "reason": "new-origin",
    }


async def push_flag(flag: dict, identity_summary: dict) -> None:
    r = get_redis()
    record = {
        **flag, **identity_summary,
        "ts": datetime.now(timezone.utc).isoformat(),
    }
    pipe = r.pipeline()
    pipe.lpush("shadow:flags", json.dumps(record))
    pipe.ltrim("shadow:flags", 0, FLAGS_MAX - 1)
    await pipe.execute()


async def get_flags(limit: int = 20) -> list[dict]:
    r = get_redis()
    raw = await r.lrange("shadow:flags", 0, limit - 1)
    out = []
    for item in raw:
        try:
            out.append(json.loads(item))
        except json.JSONDecodeError:
            continue
    return out