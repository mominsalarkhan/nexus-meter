"""NEXUS data model.

Four core tables for Sprint 1:
  - nexus_keys:       virtual API keys -> identity resolution (who made the call)
  - usage_events:     one row per intercepted AI call, fully tagged
  - policies:         allow / warn / block rules
  - budgets:          spend ceilings per scope (user / team / department)
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import (
    JSON, Boolean, DateTime, Float, ForeignKey, Index, Integer, String, Text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def new_id() -> str:
    return str(uuid.uuid4())


class Base(DeclarativeBase):
    pass


class NexusKey(Base):
    """Virtual key issued by NEXUS. Clients call the proxy with this key;
    NEXUS resolves it to a human identity + org context, then attaches the
    real provider credential upstream. This is how every call gets attributed
    to an individual, never just a service account."""

    __tablename__ = "nexus_keys"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    key_hash: Mapped[str] = mapped_column(String(64), unique=True, index=True)  # sha256
    key_prefix: Mapped[str] = mapped_column(String(12))  # "nx-a1b2c3" for display

    # Identity resolution — the core of Pillar 1
    user_id: Mapped[str] = mapped_column(String(128), index=True)
    user_email: Mapped[str] = mapped_column(String(256))
    team: Mapped[str] = mapped_column(String(128), index=True)
    department: Mapped[str] = mapped_column(String(128), index=True)
    cost_center: Mapped[str] = mapped_column(String(64), default="")
    project: Mapped[str] = mapped_column(String(128), default="")
    rate_limit_per_minute: Mapped[int] = mapped_column(Integer, default=300)

    active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class UsageEvent(Base):
    """One row per AI call through the proxy. The atomic unit of NEXUS:
    everything downstream (ROI, compliance, dashboards) is built on this."""

    __tablename__ = "usage_events"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)

    # Who (identity resolution)
    nexus_key_id: Mapped[str] = mapped_column(String(36), ForeignKey("nexus_keys.id"), index=True)
    user_id: Mapped[str] = mapped_column(String(128), index=True)
    team: Mapped[str] = mapped_column(String(128), index=True)
    department: Mapped[str] = mapped_column(String(128), index=True)
    cost_center: Mapped[str] = mapped_column(String(64), default="")
    project: Mapped[str] = mapped_column(String(128), default="")

    # What
    provider: Mapped[str] = mapped_column(String(32), index=True)   # openai | anthropic
    model: Mapped[str] = mapped_column(String(128), index=True)
    endpoint: Mapped[str] = mapped_column(String(256))

    # Cost & performance
    input_tokens: Mapped[int] = mapped_column(Integer, default=0)
    output_tokens: Mapped[int] = mapped_column(Integer, default=0)
    cost_usd: Mapped[float] = mapped_column(Float, default=0.0)
    latency_ms: Mapped[int] = mapped_column(Integer, default=0)
    status_code: Mapped[int] = mapped_column(Integer, default=0)

    # Governance
    data_classification: Mapped[str] = mapped_column(String(32), default="unclassified")
    policy_action: Mapped[str] = mapped_column(String(16), default="allow")  # allow|warn|block
    policy_id: Mapped[str | None] = mapped_column(String(36), nullable=True)

    # Extensibility — raw tags, request metadata (never prompt bodies by default)
    tags: Mapped[dict] = mapped_column(JSON, default=dict)

    __table_args__ = (
        Index("ix_usage_dept_ts", "department", "ts"),
        Index("ix_usage_team_ts", "team", "ts"),
        Index("ix_usage_model_ts", "model", "ts"),
    )


class Policy(Base):
    """Declarative governance rule evaluated at the proxy layer.

    Examples:
      match={"data_classification": "pii", "provider": "openai"} action="block"
      match={"model": "gpt-4o"} action="warn"  (steer to cheaper models)
    """

    __tablename__ = "policies"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    name: Mapped[str] = mapped_column(String(128))
    description: Mapped[str] = mapped_column(Text, default="")
    match: Mapped[dict] = mapped_column(JSON)            # field -> required value
    action: Mapped[str] = mapped_column(String(16))      # allow | warn | block
    priority: Mapped[int] = mapped_column(Integer, default=100)  # lower wins
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Budget(Base):
    """Spend ceiling for a scope. Enforced in real time via Redis counters;
    Postgres is the source of truth for the configured limits."""

    __tablename__ = "budgets"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    scope_type: Mapped[str] = mapped_column(String(16))   # user | team | department
    scope_value: Mapped[str] = mapped_column(String(128), index=True)
    monthly_limit_usd: Mapped[float] = mapped_column(Float)
    hard_block: Mapped[bool] = mapped_column(Boolean, default=False)
    # hard_block=False -> warn + log overruns; True -> reject calls at the proxy
    active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)