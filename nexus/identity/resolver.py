"""Identity resolution.

The compliance gap NEXUS fixes at the infrastructure level: AI calls made
under shared service accounts with no record of which individual directed
the access. Every client gets a *virtual NEXUS key* tied to a real person
and org context. The proxy resolves it on every request, then swaps in the
real provider credential upstream — so provider keys never leave NEXUS.
"""
import hashlib
import secrets
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.db.models import NexusKey


@dataclass(frozen=True)
class Identity:
    key_id: str
    user_id: str
    user_email: str
    team: str
    department: str
    cost_center: str
    project: str
    rate_limit_per_minute: int


def hash_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode()).hexdigest()


def generate_key() -> tuple[str, str, str]:
    """Returns (raw_key, key_hash, key_prefix). Raw key is shown once."""
    raw = "nx-" + secrets.token_urlsafe(32)
    return raw, hash_key(raw), raw[:12]


async def resolve_identity(session: AsyncSession, raw_key: str) -> Identity | None:
    """Resolve a bearer key to a human identity. None = unknown/revoked key."""
    result = await session.execute(
        select(NexusKey).where(
            NexusKey.key_hash == hash_key(raw_key),
            NexusKey.active.is_(True),
        )
    )
    key = result.scalar_one_or_none()
    if key is None:
        return None
    return Identity(
        key_id=key.id,
        user_id=key.user_id,
        user_email=key.user_email,
        team=key.team,
        department=key.department,
        cost_center=key.cost_center,
        project=key.project,
        rate_limit_per_minute=key.rate_limit_per_minute,
    )