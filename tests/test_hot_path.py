"""Tests for the cache and the batched event writer. No DB or Redis needed."""
import asyncio
import json
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from nexus.proxy import cache as cache_module
from nexus.proxy import event_writer
from nexus.proxy.cache import TTLCache
from nexus.proxy.event_writer import EventWriter
from nexus.spend.counters import check_budgets

EVENT = {"nexus_key_id": "k", "user_id": "u", "team": "t", "department": "d",
         "provider": "openai", "model": "m", "endpoint": "/x"}
SCOPES = [("user", "u"), ("team", "t")]


@pytest.fixture
def stores(monkeypatch):
    """Fake Postgres, ClickHouse and Redis that can be told to fail."""
    class Stores:
        postgres, clickhouse, spend = [], [], {}
        postgres_up, redis_up, clickhouse_failures = True, True, 0
    s = Stores()
    s.postgres, s.clickhouse, s.spend = [], [], {}

    async def insert(rows):
        await asyncio.sleep(0)
        if not s.postgres_up:
            raise ConnectionError("postgres down")
        if any(r["model"] == "bad" for r in rows):
            raise ValueError("bad row")
        s.postgres.extend(rows)

    async def ok():
        return s.postgres_up

    async def spend(totals):
        if not s.redis_up:
            raise ConnectionError("redis down")
        for scope, cost in totals.items():
            s.spend[scope] = s.spend.get(scope, 0) + cost

    def clickhouse(rows):
        if s.clickhouse_failures:
            s.clickhouse_failures -= 1
            raise ConnectionError("clickhouse down")
        s.clickhouse.extend(rows)

    monkeypatch.setattr(event_writer, "_insert_postgres", insert)
    monkeypatch.setattr(event_writer, "_postgres_ok", ok)
    monkeypatch.setattr(event_writer, "record_spend_totals", spend)
    monkeypatch.setattr(event_writer.clickhouse, "insert_events", clickhouse)
    monkeypatch.setattr(event_writer, "FLUSH_INTERVAL", 0.01)
    monkeypatch.setattr(event_writer, "CLICKHOUSE_RETRY", 0.001)
    return s


def test_every_event_is_written_once(stores):
    async def run():
        w = EventWriter()
        w.start()
        for i in range(2500):
            w.submit(EVENT, SCOPES, 0.01)
            if i % 100 == 0:
                await asyncio.sleep(0.001)
        await w.stop()
    asyncio.run(run())
    assert len({r["id"] for r in stores.postgres}) == len(stores.postgres) == 2500
    assert len(stores.clickhouse) == 2500
    assert stores.spend[("user", "u")] == pytest.approx(25.0)


def test_postgres_outage_keeps_events(stores):
    async def run():
        w = EventWriter()
        w.start()
        stores.postgres_up = False
        for _ in range(50):
            w.submit(EVENT, SCOPES, 0)
        await asyncio.sleep(0.05)
        assert stores.postgres == []
        stores.postgres_up = True
        await w.stop()
    asyncio.run(run())
    assert len(stores.postgres) == len(stores.clickhouse) == 50


def test_redis_outage_does_not_stop_the_audit_log(stores):
    async def run():
        w = EventWriter()
        w.start()
        stores.redis_up = False
        w.submit(EVENT, SCOPES, 1.5)
        await asyncio.sleep(0.05)
        assert len(stores.postgres) == 1 and stores.spend == {}
        stores.redis_up = True
        await w.stop()
    asyncio.run(run())
    assert stores.spend[("team", "t")] == pytest.approx(1.5)


def test_one_bad_row_does_not_block_the_rest(stores):
    async def run():
        w = EventWriter()
        w.start()
        for model in ("m", "bad", "m"):
            w.submit({**EVENT, "model": model}, SCOPES, 0)
        await w.stop()
    asyncio.run(run())
    assert len(stores.postgres) == len(stores.clickhouse) == 2


def test_clickhouse_retries(stores):
    async def run():
        w = EventWriter()
        w.start()
        stores.clickhouse_failures = 3
        w.submit(EVENT, SCOPES, 0)
        await w.stop()
    asyncio.run(run())
    assert len(stores.clickhouse) == 1


def test_kafka_outage_does_not_stop_the_audit_log(stores, monkeypatch):
    """Events wait in the queue and go out once Kafka is back."""
    published, up = [], False

    async def publish(rows):
        if not up:
            raise ConnectionError("kafka down")
        published.extend(rows)

    monkeypatch.setattr(event_writer.settings, "kafka_bootstrap", "kafka:9092")
    monkeypatch.setattr(event_writer.kafka, "publish", publish)

    async def run():
        nonlocal up
        w = EventWriter()
        w.start()
        for _ in range(1200):
            w.submit(EVENT, SCOPES, 0)
        await asyncio.sleep(0.05)
        assert len(stores.postgres) == 1200 and published == []
        up = True
        await w.stop()
    asyncio.run(run())
    assert [r["id"] for r in published] == [r["id"] for r in stores.postgres]


def test_kafka_is_off_by_default(stores):
    async def run():
        w = EventWriter()
        w.start()
        w.submit(EVENT, SCOPES, 0)
        await w.stop()
        assert not w._kafka
    asyncio.run(run())


def test_kafka_message():
    ts = datetime(2027, 1, 1, tzinfo=timezone.utc)
    key, value = event_writer.kafka.encode(
        {**EVENT, "id": "1", "ts": ts, "cost_usd": 0.5, "tags": {"note": "private"}})
    body = json.loads(value)
    assert key == b"u"
    assert body["ts_ms"] == 1798761600000 and body["cost_usd"] == 0.5
    assert "tags" not in body


def test_cache_loads_once_under_concurrency():
    calls = 0

    async def load():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        return "value"

    async def run():
        cache = TTLCache(ttl=60)
        assert set(await asyncio.gather(*(cache.get("k", load) for _ in range(50)))) == {"value"}
        cache.clear()
        await cache.get("k", load)
    asyncio.run(run())
    assert calls == 2


def test_cache_drops_value_loaded_before_a_clear():
    """A key revoked while it is being loaded must not get cached."""
    async def run():
        cache = TTLCache(ttl=60)
        started = asyncio.Event()

        async def slow():
            started.set()
            await asyncio.sleep(0.01)
            return "old"

        async def new():
            return "new"

        task = asyncio.create_task(cache.get("k", slow))
        await started.wait()
        cache.clear()
        await task
        assert await cache.get("k", new) == "new"
    asyncio.run(run())


def test_cache_never_stores_none():
    async def run():
        cache = TTLCache(ttl=60)

        async def missing():
            return None

        async def found():
            return "key"
        assert await cache.get("k", missing) is None
        assert await cache.get("k", found) == "key"
    asyncio.run(run())


def test_version_change_clears_every_cache():
    """This is how a revoked key stops working in all workers at once."""
    async def run():
        async def load():
            return "key"
        cache_module.sync("1")
        await cache_module.identities.get("k", load)
        assert cache_module.sync("1") is False
        assert cache_module.identities._data
        assert cache_module.sync("2") is True
        assert not cache_module.identities._data
    asyncio.run(run())


def budget(scope_type, value, limit, hard):
    return SimpleNamespace(scope_type=scope_type, scope_value=value,
                           monthly_limit_usd=limit, hard_block=hard)


def test_budgets():
    spend = {("user", "u"): 5.0, ("department", "d"): 100.0}
    soft, hard = budget("user", "u", 5, False), budget("department", "d", 50, True)
    assert check_budgets([], spend) == (True, None)
    assert check_budgets([budget("department", "other", 1, True)], spend) == (True, None)
    assert check_budgets([budget("department", "d", 101, True)], spend) == (True, None)
    allowed, message = check_budgets([soft], spend)
    assert allowed and "over its monthly" in message
    # A soft warning must not hide a hard block that comes after it.
    assert check_budgets([soft, hard], spend)[0] is False
