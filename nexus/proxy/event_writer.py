"""Background writer for usage events.

Before, every request wrote its own row to Postgres and ClickHouse. Each write
needed a second database connection while the request still held its first, so
the pool deadlocked at about 50 clients. Now requests add events to a queue
and one task writes them in batches.

  - Redis spend counters: updated once per batch.
  - Postgres (system of record): kept in the queue and retried until it works.
  - ClickHouse (analytics copy): written separately, so it can't slow Postgres.
  - Kafka (live stream, optional): also separate. Read by the Flink job in
    streaming/job.sql.

Trade-off: a hard crash can lose events still in the queue, which normally
covers one FLUSH_INTERVAL. A normal shutdown writes everything first.
"""
import asyncio
import logging
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from itertools import islice

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert

from nexus.analytics import clickhouse
from nexus.config import get_settings
from nexus.db.database import SessionLocal
from nexus.db.models import UsageEvent
from nexus.spend.counters import record_spend_totals
from nexus.streaming import kafka

logger = logging.getLogger("nexus.events")
settings = get_settings()

FLUSH_INTERVAL = 0.2      # seconds
MAX_BATCH = 500
MAX_PENDING = 200_000     # memory limit if a store is down for a long time
CLICKHOUSE_ATTEMPTS = 5
CLICKHOUSE_RETRY = 0.5    # seconds, grows with each attempt
KAFKA_TIMEOUT = 10        # seconds for one batch

DEFAULTS = {
    "cost_center": "", "project": "", "input_tokens": 0, "output_tokens": 0,
    "cost_usd": 0.0, "latency_ms": 0, "status_code": 0,
    "data_classification": "unclassified", "policy_action": "allow",
    "policy_id": None,
}


async def _insert_postgres(rows: list[dict]) -> None:
    # on_conflict: a retry after a lost reply must not duplicate saved rows.
    statement = insert(UsageEvent.__table__).on_conflict_do_nothing(index_elements=["id"])
    async with SessionLocal() as session:
        await session.execute(statement, rows)
        await session.commit()


async def _postgres_ok() -> bool:
    try:
        async with SessionLocal() as session:
            await session.execute(text("select 1"))
        return True
    except Exception:
        return False


class EventWriter:
    def __init__(self):
        self._postgres: deque[dict] = deque()
        self._clickhouse: deque[dict] = deque()
        self._kafka: deque[dict] = deque()
        self._spend: dict[tuple[str, str], float] = defaultdict(float)
        self._workers: list[tuple[asyncio.Task, asyncio.Event]] = []

    def submit(self, event: dict, scopes: list[tuple[str, str]], cost: float) -> None:
        """Queue one event. Never waits, so it's safe on the request path."""
        if len(self._postgres) >= MAX_PENDING:
            logger.error("event queue full, dropping usage event")
            return
        row = {**DEFAULTS, **event}
        row["id"] = str(uuid.uuid4())
        row["ts"] = datetime.now(timezone.utc)
        row["tags"] = row.get("tags") or {}
        self._postgres.append(row)
        if cost > 0:
            for scope in scopes:
                self._spend[scope] += cost

    def start(self) -> None:
        flushes = [self._flush_main, self._flush_clickhouse]
        if settings.kafka_bootstrap:
            flushes.append(self._flush_kafka)
        for flush in flushes:
            stop = asyncio.Event()
            self._workers.append((asyncio.create_task(self._run(flush, stop)), stop))

    async def stop(self, timeout: float = 10) -> None:
        """Write what's left, then stop. Postgres goes first because it feeds
        the ClickHouse and Kafka queues."""
        for task, stop in self._workers:
            stop.set()
            try:
                await asyncio.wait_for(task, timeout)
            except Exception:
                logger.error("event writer did not finish in time")
        self._workers.clear()
        if self._postgres or self._clickhouse or self._kafka:
            logger.error("shutdown lost %d postgres, %d clickhouse and %d kafka events",
                         len(self._postgres), len(self._clickhouse), len(self._kafka))

    async def _run(self, flush, stop: asyncio.Event) -> None:
        delay = FLUSH_INTERVAL
        while True:
            stopping = stop.is_set()
            try:
                await flush()
                delay = FLUSH_INTERVAL
                if stopping:
                    return
            except Exception:
                delay = min(delay * 2, 5)
                logger.warning("event flush failed, retrying in %.1fs", delay, exc_info=True)
            await asyncio.sleep(delay)

    async def _flush_main(self) -> None:
        await self._flush_spend()
        while self._postgres:
            batch = list(islice(self._postgres, MAX_BATCH))
            try:
                await _insert_postgres(batch)
                saved = batch
            except Exception:
                if not await _postgres_ok():
                    raise  # database problem: keep everything queued and retry
                saved = await self._insert_one_by_one(batch)
            for _ in batch:  # leave the queue only once Postgres has them
                self._postgres.popleft()
            if len(self._clickhouse) < MAX_PENDING:
                self._clickhouse.extend(saved)
            else:
                logger.error("clickhouse queue full, skipping %d analytics rows", len(saved))
            if settings.kafka_bootstrap:
                if len(self._kafka) < MAX_PENDING:
                    self._kafka.extend(saved)
                else:
                    logger.error("kafka queue full, skipping %d events", len(saved))

    async def _insert_one_by_one(self, batch: list[dict]) -> list[dict]:
        """One bad row must not block the rest."""
        saved = []
        for row in batch:
            try:
                await _insert_postgres([row])
                saved.append(row)
            except Exception:
                if not await _postgres_ok():
                    raise
                logger.exception("rejected usage event %s", row["id"])
        return saved

    async def _flush_spend(self) -> None:
        if not self._spend:
            return
        totals, self._spend = self._spend, defaultdict(float)
        try:
            await record_spend_totals(totals)
        except Exception:
            for scope, cost in totals.items():
                self._spend[scope] += cost
            # Redis being down must not stop the audit log.
            logger.warning("could not update spend counters, will retry", exc_info=True)

    async def _flush_clickhouse(self) -> None:
        while self._clickhouse:
            batch = list(islice(self._clickhouse, MAX_BATCH * 10))
            for attempt in range(1, CLICKHOUSE_ATTEMPTS + 1):
                try:
                    await asyncio.to_thread(clickhouse.insert_events, batch)
                    break
                except Exception:
                    if attempt == CLICKHOUSE_ATTEMPTS:
                        logger.error("clickhouse insert failed %d times, skipping %d rows "
                                     "(postgres has them)", attempt, len(batch), exc_info=True)
                    else:
                        await asyncio.sleep(CLICKHOUSE_RETRY * attempt)
            for _ in batch:
                self._clickhouse.popleft()

    async def _flush_kafka(self) -> None:
        while self._kafka:
            batch = list(islice(self._kafka, MAX_BATCH))
            # If this fails the batch stays queued and _run tries it again.
            await asyncio.wait_for(kafka.publish(batch), KAFKA_TIMEOUT)
            for _ in batch:
                self._kafka.popleft()


writer = EventWriter()
