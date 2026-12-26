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

    # Kafka (live stream of usage events). Empty = streaming off.
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "")
    kafka_topic: str = os.getenv("KAFKA_TOPIC", "nexus.usage")

    # Upstream providers
    openai_base_url: str = os.getenv("OPENAI_BASE_URL", "https://api.openai.com")
    anthropic_base_url: str = os.getenv("ANTHROPIC_BASE_URL", "https://api.anthropic.com")

    # Proxy behavior
    upstream_timeout_seconds: float = float(os.getenv("UPSTREAM_TIMEOUT", "120"))
    fail_open: bool = os.getenv("NEXUS_FAIL_OPEN", "true").lower() == "true"
    # fail_open=True: if Redis/Postgres are down, proxy still forwards traffic
    # (availability over enforcement). Flip to false for strict-governance mode.

    # Database connections per worker. Requests only borrow one for a moment,
    # so this can stay small. Postgres allows 100 in total by default.
    db_pool_size: int = int(os.getenv("NEXUS_DB_POOL", "5"))
    db_max_overflow: int = int(os.getenv("NEXUS_DB_OVERFLOW", "5"))

    # How long keys, policies and budgets stay cached in the proxy.
    cache_ttl_seconds: float = float(os.getenv("NEXUS_CACHE_TTL", "5"))

    # Admin
    admin_api_key: str = os.getenv("NEXUS_ADMIN_KEY", "change-me-in-prod")

    # ── Budget alerting ──────────────────────────────────────────────
    # Monitor checks every active budget against live spend on this cadence.
    alert_interval_seconds: int = int(os.getenv("ALERT_INTERVAL", "60"))
    # Fractions of the monthly limit that trip warning / critical alerts.
    alert_warn_ratio: float = float(os.getenv("ALERT_WARN_RATIO", "0.8"))
    alert_critical_ratio: float = float(os.getenv("ALERT_CRITICAL_RATIO", "1.0"))

    # Slack: paste an incoming-webhook URL to get pings. Empty = disabled.
    slack_webhook_url: str = os.getenv("SLACK_WEBHOOK_URL", "")

    # Email (SMTP): all five must be set for email to send. Empty = disabled.
    smtp_host: str = os.getenv("SMTP_HOST", "")
    smtp_port: int = int(os.getenv("SMTP_PORT", "587"))
    smtp_user: str = os.getenv("SMTP_USER", "")
    smtp_password: str = os.getenv("SMTP_PASSWORD", "")
    alert_email_to: str = os.getenv("ALERT_EMAIL_TO", "")


@lru_cache
def get_settings() -> Settings:
    return Settings()