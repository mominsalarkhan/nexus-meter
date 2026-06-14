"""ClickHouse analytics engine.

Postgres is the system of record (audit trail, exact rows, joins to keys
and policies). ClickHouse is the analytics engine: a columnar copy of every
usage event, built for the aggregation queries dashboards hammer —
"spend by department this month", "cost per model per day" — which stay
sub-second at hundreds of millions of rows.

Design rules:
  - Dual-write: every event lands in both stores; ClickHouse failures are
    logged and swallowed (Postgres never loses the truth).
  - Reads: summary endpoints try ClickHouse first, fall back to Postgres.
  - The clickhouse-connect client is synchronous; all calls here are meant
    to be wrapped in asyncio.to_thread by the caller (they already run off
    the request hot path).
"""
import json
import logging
import threading
from datetime import datetime

import clickhouse_connect

from nexus.config import get_settings

logger = logging.getLogger("nexus.analytics")
settings = get_settings()

_client = None
_lock = threading.Lock()

DDL = """
CREATE TABLE IF NOT EXISTS usage_events
(
    id                  String,
    ts                  DateTime64(3, 'UTC'),
    user_id             LowCardinality(String),
    team                LowCardinality(String),
    department          LowCardinality(String),
    cost_center         LowCardinality(String),
    project             LowCardinality(String),
    provider            LowCardinality(String),
    model               LowCardinality(String),
    endpoint            String,
    input_tokens        UInt32,
    output_tokens       UInt32,
    cost_usd            Float64,
    latency_ms          UInt32,
    status_code         UInt16,
    data_classification LowCardinality(String),
    policy_action       LowCardinality(String),
    tags                String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ts)
ORDER BY (department, team, ts)
"""

COLUMNS = [
    "id", "ts", "user_id", "team", "department", "cost_center", "project",
    "provider", "model", "endpoint", "input_tokens", "output_tokens",
    "cost_usd", "latency_ms", "status_code", "data_classification",
    "policy_action", "tags",
]

# Whitelisted grouping columns (guards against injection via query params)
GROUPABLE = {
    "department": "department",
    "team": "team",
    "user": "user_id",
    "model": "model",
    "provider": "provider",
    "classification": "data_classification",
}


def get_client():
    """Lazily create one shared client (thread-safe)."""
    global _client
    with _lock:
        if _client is None:
            _client = clickhouse_connect.get_client(
                host=settings.clickhouse_host,
                port=settings.clickhouse_port,
                username=settings.clickhouse_user,
                password=settings.clickhouse_password,
                database=settings.clickhouse_db,
            )
        return _client


def init_schema() -> None:
    get_client().command(DDL)
    logger.info("clickhouse schema ready")


def insert_event(event: dict) -> None:
    """Insert one usage event. `event` uses the same field names as the
    Postgres UsageEvent model. Failures raise — the caller decides whether
    to swallow (dual-write does; Postgres is the source of truth)."""
    row = [
        event.get("id", ""),
        event.get("ts", datetime.utcnow()),
        event.get("user_id", ""),
        event.get("team", ""),
        event.get("department", ""),
        event.get("cost_center", ""),
        event.get("project", ""),
        event.get("provider", ""),
        event.get("model", ""),
        event.get("endpoint", ""),
        int(event.get("input_tokens", 0)),
        int(event.get("output_tokens", 0)),
        float(event.get("cost_usd", 0.0)),
        int(event.get("latency_ms", 0)),
        int(event.get("status_code", 0)),
        event.get("data_classification", "unclassified"),
        event.get("policy_action", "allow"),
        json.dumps(event.get("tags") or {}),
    ]
    get_client().insert("usage_events", [row], column_names=COLUMNS)


def summary(group_by: str, start: datetime | None, end: datetime | None) -> list[dict]:
    """Aggregated rollup — the query dashboards live on."""
    column = GROUPABLE[group_by]  # KeyError on bad input = caller's 422
    where, params = [], {}
    if start:
        where.append("ts >= %(start)s")
        params["start"] = start
    if end:
        where.append("ts <= %(end)s")
        params["end"] = end
    where_sql = ("WHERE " + " AND ".join(where)) if where else ""

    result = get_client().query(
        f"""
        SELECT
            {column}                AS grp,
            count()                 AS calls,
            sum(input_tokens)       AS input_tokens,
            sum(output_tokens)      AS output_tokens,
            sum(cost_usd)           AS cost_usd,
            avg(latency_ms)         AS avg_latency_ms
        FROM usage_events
        {where_sql}
        GROUP BY grp
        ORDER BY cost_usd DESC
        """,
        parameters=params,
    )
    return [
        {
            "group": r[0],
            "calls": int(r[1]),
            "input_tokens": int(r[2]),
            "output_tokens": int(r[3]),
            "cost_usd": round(float(r[4]), 4),
            "avg_latency_ms": int(r[5]),
        }
        for r in result.result_rows
    ]