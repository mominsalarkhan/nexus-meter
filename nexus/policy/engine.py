"""Policy engine.

Evaluates declarative rules against the request context *before* it leaves
the building. Rules are simple field-match dictionaries (Sprint 1); the
shape is deliberately forward-compatible with a richer DSL later.

Context fields available for matching:
  provider, model, endpoint, data_classification,
  user_id, team, department, cost_center, project
"""
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.db.models import Policy


@dataclass(frozen=True)
class PolicyDecision:
    action: str                 # allow | warn | block
    policy_id: str | None = None
    policy_name: str | None = None
    reason: str | None = None


ALLOW = PolicyDecision(action="allow")


def _matches(rule_match: dict, context: dict) -> bool:
    """Every field in the rule must equal the context value.
    Values may be a list (any-of) or "*" (field merely present/non-empty)."""
    for field, expected in rule_match.items():
        actual = context.get(field)
        if expected == "*":
            if not actual:
                return False
        elif isinstance(expected, list):
            if actual not in expected:
                return False
        elif actual != expected:
            return False
    return True


async def evaluate(session: AsyncSession, context: dict) -> PolicyDecision:
    """Return the decision of the highest-priority (lowest number) matching
    rule. No match -> allow."""
    return decide(await load_policies(session), context)


async def load_policies(session: AsyncSession) -> list[Policy]:
    result = await session.execute(
        select(Policy).where(Policy.active.is_(True)).order_by(Policy.priority)
    )
    return list(result.scalars())


def decide(policies: list[Policy], context: dict) -> PolicyDecision:
    """First matching rule wins. Policies must be sorted by priority."""
    for policy in policies:
        if _matches(policy.match, context):
            return PolicyDecision(
                action=policy.action,
                policy_id=policy.id,
                policy_name=policy.name,
                reason=policy.description or policy.name,
            )
    return ALLOW
