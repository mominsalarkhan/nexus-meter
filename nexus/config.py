"""NEXUS configuration. All settings are environment-driven (12-factor)."""
import os
from functools import lru_cache


class Settings:
    # Core
    app_name: str = "NEXUS Meter"
    environment: str = os.getenv("NEXUS_ENV", "development")

    # Database
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql+asyncpg://nexus:nexus@localhost:5432/nexus",
    )

    # Redis (real-time spend counters, rate limits)
    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    # ClickHouse (analytics engine — Postgres remains the system of record)
    clickhouse_host: str = os.getenv("CLICKHOUSE_HOST", "localhost")
    clickhouse_port: int = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    clickhouse_user: str = os.getenv("CLICKHOUSE_USER", "nexus")
    clickhouse_password: str = os.getenv("CLICKHOUSE_PASSWORD", "nexus")
    clickhouse_db: str = os.getenv("CLICKHOUSE_DB", "nexus")

    # Upstream providers
    openai_base_url: str = os.getenv("OPENAI_BASE_URL", "https://api.openai.com")
    anthropic_base_url: str = os.getenv("ANTHROPIC_BASE_URL", "https://api.anthropic.com")

    # Proxy behavior
    upstream_timeout_seconds: float = float(os.getenv("UPSTREAM_TIMEOUT", "120"))
    fail_open: bool = os.getenv("NEXUS_FAIL_OPEN", "true").lower() == "true"
    # fail_open=True: if Redis/Postgres are down, proxy still forwards traffic
    # (availability over enforcement). Flip to false for strict-governance mode.

    # Admin
    admin_api_key: str = os.getenv("NEXUS_ADMIN_KEY", "change-me-in-prod")


@lru_cache
def get_settings() -> Settings:
    return Settings()