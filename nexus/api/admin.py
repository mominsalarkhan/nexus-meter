"""Admin API — the management plane.

Everything the Sprint 3 React dashboard will consume:
  POST /admin/keys            issue a virtual key for an employee
  GET  /admin/usage/summary   spend rollups by department / team / model / user
  GET  /admin/usage/events    raw event log (audit-trail export)
  POST /admin/policies        create allow/warn/block rules
  POST /admin/budgets         set monthly spend ceilings
  GET  /admin/spend/live      real-time Redis counters

Auth: single admin bearer key for the MVP. Replace with SSO + RBAC in Phase 2.
"""
import asyncio
import logging
from datetime import datetime

from fastapi import APIRouter, Depends, Header, HTTPException, Query
from pydantic import BaseModel, Field
from sqlalchemy import desc, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.analytics import clickhouse
from nexus.config import get_settings
from nexus.db.database import get_session
from nexus.db.models import Budget, NexusKey, Policy, UsageEvent
from nexus.identity.resolver import generate_key
from nexus.proxy import cache
from nexus.spend.counters import get_spend

settings = get_settings()
logger = logging.getLogger("nexus.admin")
router = APIRouter(prefix="/admin", tags=["admin"])


def require_admin(authorization: str = Header(default="")) -> None:
    if authorization != f"Bearer {settings.admin_api_key}":
        raise HTTPException(status_code=401, detail="admin key required")


# ── Keys ─────────────────────────────────────────────────────────────────

class KeyCreate(BaseModel):
    user_id: str
    user_email: str
    team: str
    department: str
    cost_center: str = ""
    project: str = ""
    rate_limit_per_minute: int = 300


@router.post("/keys", dependencies=[Depends(require_admin)])
async def create_key(body: KeyCreate, session: AsyncSession = Depends(get_session)):
    raw, key_hash, prefix = generate_key()
    key = NexusKey(key_hash=key_hash, key_prefix=prefix, **body.model_dump())
    session.add(key)
    await session.commit()
    return {
        "id": key.id,
        "key": raw,  # shown exactly once — only the hash is stored
        "note": "Store this key now. It cannot be retrieved again.",
    }


@router.delete("/keys/{key_id}", dependencies=[Depends(require_admin)])
async def revoke_key(key_id: str, session: AsyncSession = Depends(get_session)):
    key = await session.get(NexusKey, key_id)
    if key is None:
        raise HTTPException(status_code=404, detail="key not found")
    key.active = False
    await session.commit()
    await cache.config_changed()
    return {"revoked": key_id}


# ── Usage analytics ──────────────────────────────────────────────────────

GROUPABLE = {
    "department": UsageEvent.department,
    "team": UsageEvent.team,
    "user": UsageEvent.user_id,
    "model": UsageEvent.model,
    "provider": UsageEvent.provider,
    "classification": UsageEvent.data_classification,
}


@router.get("/usage/summary", dependencies=[Depends(require_admin)])
async def usage_summary(
    group_by: str = Query(
        "department",
        pattern="^(" + "|".join(sorted(GROUPABLE)) + ")$",
        json_schema_extra={"enum": sorted(GROUPABLE)},
    ),
    start: datetime | None = None,
    end: datetime | None = None,
    session: AsyncSession = Depends(get_session),
):
    """Spend rollups. Served from ClickHouse (built for this); falls back
    to Postgres transparently if the analytics store is unavailable."""
    try:
        rows = await asyncio.to_thread(clickhouse.summary, group_by, start, end)
        return {"group_by": group_by, "source": "clickhouse", "rows": rows}
    except Exception:
        logger.warning("clickhouse summary failed; falling back to postgres",
                       exc_info=True)

    column = GROUPABLE[group_by]
    stmt = select(
        column.label("group"),
        func.count(UsageEvent.id).label("calls"),
        func.coalesce(func.sum(UsageEvent.input_tokens), 0).label("input_tokens"),
        func.coalesce(func.sum(UsageEvent.output_tokens), 0).label("output_tokens"),
        func.coalesce(func.sum(UsageEvent.cost_usd), 0.0).label("cost_usd"),
        func.coalesce(func.avg(UsageEvent.latency_ms), 0).label("avg_latency_ms"),
    )
    if start:
        stmt = stmt.where(UsageEvent.ts >= start)
    if end:
        stmt = stmt.where(UsageEvent.ts <= end)
    stmt = stmt.group_by(column).order_by(desc("cost_usd"))
    rows = (await session.execute(stmt)).all()
    return {
        "group_by": group_by,
        "source": "postgres",
        "rows": [
            {
                "group": r.group,
                "calls": r.calls,
                "input_tokens": int(r.input_tokens),
                "output_tokens": int(r.output_tokens),
                "cost_usd": round(float(r.cost_usd), 4),
                "avg_latency_ms": int(r.avg_latency_ms),
            }
            for r in rows
        ],
    }


@router.get("/usage/events", dependencies=[Depends(require_admin)])
async def usage_events(
    limit: int = Query(100, le=1000),
    offset: int = 0,
    department: str | None = None,
    user_id: str | None = None,
    policy_action: str | None = None,
    session: AsyncSession = Depends(get_session),
):
    """Raw event log — the seed of the NEXUS Comply audit trail."""
    stmt = select(UsageEvent).order_by(desc(UsageEvent.ts))
    if department:
        stmt = stmt.where(UsageEvent.department == department)
    if user_id:
        stmt = stmt.where(UsageEvent.user_id == user_id)
    if policy_action:
        stmt = stmt.where(UsageEvent.policy_action == policy_action)
    events = (await session.execute(stmt.limit(limit).offset(offset))).scalars().all()
    return {
        "events": [
            {
                "id": e.id, "ts": e.ts.isoformat(), "user_id": e.user_id,
                "team": e.team, "department": e.department,
                "provider": e.provider, "model": e.model, "endpoint": e.endpoint,
                "input_tokens": e.input_tokens, "output_tokens": e.output_tokens,
                "cost_usd": e.cost_usd, "latency_ms": e.latency_ms,
                "status_code": e.status_code,
                "data_classification": e.data_classification,
                "policy_action": e.policy_action, "tags": e.tags,
            }
            for e in events
        ]
    }


# ── Policies ─────────────────────────────────────────────────────────────

class PolicyCreate(BaseModel):
    name: str
    description: str = ""
    match: dict = Field(
        ..., examples=[{"data_classification": "pii", "provider": "openai"}]
    )
    action: str = Field(..., pattern="^(allow|warn|block)$")
    priority: int = 100


@router.post("/policies", dependencies=[Depends(require_admin)])
async def create_policy(body: PolicyCreate, session: AsyncSession = Depends(get_session)):
    policy = Policy(**body.model_dump())
    session.add(policy)
    await session.commit()
    await cache.config_changed()
    return {"id": policy.id, "name": policy.name}


@router.get("/policies", dependencies=[Depends(require_admin)])
async def list_policies(session: AsyncSession = Depends(get_session)):
    policies = (await session.execute(
        select(Policy).where(Policy.active.is_(True)).order_by(Policy.priority)
    )).scalars().all()
    return {"policies": [
        {"id": p.id, "name": p.name, "match": p.match,
         "action": p.action, "priority": p.priority}
        for p in policies
    ]}


# ── Budgets ──────────────────────────────────────────────────────────────

class BudgetCreate(BaseModel):
    scope_type: str = Field(..., pattern="^(user|team|department)$")
    scope_value: str
    monthly_limit_usd: float = Field(..., gt=0)
    hard_block: bool = False


@router.post("/budgets", dependencies=[Depends(require_admin)])
async def create_budget(body: BudgetCreate, session: AsyncSession = Depends(get_session)):
    budget = Budget(**body.model_dump())
    session.add(budget)
    await session.commit()
    await cache.config_changed()
    return {"id": budget.id}


@router.get("/spend/live", dependencies=[Depends(require_admin)])
async def live_spend(
    scope_type: str = Query(..., pattern="^(user|team|department)$"),
    scope_value: str = Query(...),
):
    """Real-time month-to-date spend straight from Redis — zero query lag."""
    return {
        "scope_type": scope_type,
        "scope_value": scope_value,
        "month_to_date_usd": round(await get_spend(scope_type, scope_value), 4),
    }


@router.get("/alerts", dependencies=[Depends(require_admin)])
async def recent_alerts(limit: int = Query(20, le=50)):
    """Recent budget alerts for the dashboard panel."""
    from nexus.alerts import state
    return {"alerts": await state.get_recent(limit)}


@router.get("/shadow/flags", dependencies=[Depends(require_admin)])
async def shadow_flags(limit: int = Query(20, le=50)):
    """Recent shadow-AI / origin-anomaly flags for the dashboard."""
    from nexus.shadow import detector
    return {"flags": await detector.get_flags(limit)}


# ── Finance / ROI ────────────────────────────────────────────────────────

class OutcomeValue(BaseModel):
    outcome: str
    value_usd: float = Field(..., ge=0)


class Baseline(BaseModel):
    minutes_saved_per_call: float = Field(..., gt=0)
    hourly_rate_usd: float = Field(..., gt=0)


@router.get("/finance/roi", dependencies=[Depends(require_admin)])
async def finance_roi(
    start: datetime | None = None,
    end: datetime | None = None,
):
    """The CFO view: cost, both ROI models, and the inputs behind each.
    Reads aggregates from ClickHouse; falls back to an empty rollup if the
    analytics store is unavailable."""
    from nexus.analytics import clickhouse
    from nexus.roi import engine

    try:
        tot = await asyncio.to_thread(clickhouse.totals, start, end)
        outcomes = await asyncio.to_thread(clickhouse.outcome_counts, start, end)
    except Exception:
        logger.warning("finance rollup: clickhouse unavailable", exc_info=True)
        tot = {"calls": 0, "cost_usd": 0.0, "tokens": 0,
               "successful_calls": 0, "blocked_calls": 0}
        outcomes = {}

    values = await engine.get_outcome_values()
    baseline = await engine.get_baseline()

    return {
        "period": {"start": start.isoformat() if start else None,
                   "end": end.isoformat() if end else None},
        "totals": tot,
        "outcome_roi": engine.compute_outcome_roi(outcomes, values, tot["cost_usd"]),
        "baseline_roi": engine.compute_baseline_roi(
            tot["successful_calls"], tot["cost_usd"], baseline),
        "outcome_values": values,
    }


@router.post("/finance/outcome-value", dependencies=[Depends(require_admin)])
async def set_outcome_value(body: OutcomeValue):
    from nexus.roi import engine
    values = await engine.set_outcome_value(body.outcome, body.value_usd)
    return {"outcome_values": values}


@router.post("/finance/baseline", dependencies=[Depends(require_admin)])
async def set_baseline(body: Baseline):
    from nexus.roi import engine
    return await engine.set_baseline(body.minutes_saved_per_call, body.hourly_rate_usd)


@router.post("/alerts/check", dependencies=[Depends(require_admin)])
async def trigger_check():
    """Run one budget-monitor pass immediately (don't wait for the interval).
    Handy for demos and for re-evaluating right after a budget change."""
    from nexus.alerts.monitor import check_once
    fired = await check_once()
    return {"checked": True, "alerts_fired": fired}