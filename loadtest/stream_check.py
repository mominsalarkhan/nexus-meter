"""Checks the Kafka and Flink pipeline from end to end.

    sh streaming/check.sh

Sends calls through NEXUS, waits for Flink to close the one-minute windows,
then compares its totals with what Postgres recorded for the same calls.
"""
import asyncio
import json
import os
import time

import asyncpg
from aiokafka import AIOKafkaConsumer
from bench import NEXUS, Conn, admin_post

USERS, CALLS = 5, 200        # calls per user
TIMEOUT = 240                # seconds to wait for Flink
PATH = "/proxy/openai/v1/chat/completions"


def new_key(user):
    return admin_post("/admin/keys", {
        "user_id": user, "user_email": f"{user}@example.com", "team": "platform",
        "department": "engineering", "rate_limit_per_minute": 1_000_000})["key"]


async def call(conn, times):
    for _ in range(times):
        status, _seconds = await conn.send()
        assert status == 200, f"NEXUS answered {status}"


async def postgres_totals(names):
    db = await asyncpg.connect(os.environ["DATABASE_URL"].replace("+asyncpg", ""))
    try:
        rows = await db.fetch("""
            select user_id, to_char(ts at time zone 'UTC', 'YYYY-MM-DD HH24:MI') as minute,
                   count(*) as calls, sum(cost_usd) as cost
            from usage_events where user_id = any($1) group by 1, 2""", names)
    finally:
        await db.close()
    return {(r["user_id"], r["minute"]): (r["calls"], r["cost"]) for r in rows}


async def main():
    names = [f"stream-{i}" for i in range(USERS)]
    conns = [Conn(NEXUS, PATH, new_key(name)) for name in names]
    big = Conn(NEXUS, PATH, new_key("big-spender"))
    # The fake provider reports 1M output tokens per call, so this costs real (fake) money.
    big.request = big.request.replace(b"\r\n\r\n", b"\r\nx-mock-tokens: 1000000\r\n\r\n", 1)
    ticker = Conn(NEXUS, PATH, new_key("ticker"))
    names.append("big-spender")

    consumer = AIOKafkaConsumer("nexus.spend.1m", "nexus.spend.alerts",
                                bootstrap_servers="kafka:9092", auto_offset_reset="earliest")
    await consumer.start()
    flink, alerts = {}, {}
    try:
        await asyncio.gather(*(call(c, CALLS) for c in conns), call(big, 10))
        total = USERS * CALLS + 10
        print(f"Sent {total} calls. Waiting for Flink to close the window (1 to 2 minutes)...", flush=True)

        # Event time only moves when events arrive, so keep a little traffic going.
        deadline = time.monotonic() + TIMEOUT
        while sum(calls for calls, _ in flink.values()) < total or not alerts:
            if time.monotonic() > deadline:
                raise SystemExit(f"FAIL: timed out. Flink counted "
                                 f"{sum(c for c, _ in flink.values())} of {total} calls, "
                                 f"{len(alerts)} alerts")
            await call(ticker, 1)
            for partition, messages in (await consumer.getmany(timeout_ms=1000)).items():
                for message in messages:
                    row = json.loads(message.value)
                    key = (row["user_id"], row["minute_utc"])
                    if row["user_id"] not in names:
                        continue
                    if partition.topic == "nexus.spend.alerts":
                        alerts[key] = row["cost_usd"]
                    else:
                        flink[key] = (row["calls"], row["cost_usd"])
    finally:
        await consumer.stop()

    postgres = await postgres_totals(names)
    print(f"\n{'user':<14}{'minute (UTC)':<19}{'Flink':>7}{'Postgres':>10}{'cost':>12}")
    for key in sorted(postgres):
        calls, cost = flink.get(key, (0, 0.0))
        print(f"{key[0]:<14}{key[1]:<19}{calls:>7}{postgres[key][0]:>10}{cost:>12.6f}")
    same = flink.keys() == postgres.keys() and all(
        flink[k][0] == postgres[k][0] and abs(flink[k][1] - postgres[k][1]) < 1e-6 for k in postgres)
    only_big = {user for user, _ in alerts} == {"big-spender"}
    print(f"\nTotals match Postgres: {same}\nOnly the big spender was flagged: {only_big}")
    if not (same and only_big):
        raise SystemExit("FAIL")
    print("PASS")


if __name__ == "__main__":
    asyncio.run(main())
