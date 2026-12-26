"""Load test for the NEXUS proxy.

    sh loadtest/run.sh

Measures:
  1. Added latency: the same request sent straight to the mock provider and
     through NEXUS, alternating, one at a time.
  2. Throughput: how many requests/second NEXUS handles as clients increase.
  3. Slow models: many calls in flight at once, each taking 500 ms upstream.
  4. Metering: whether every call that succeeded landed in the audit log.
"""
import asyncio
import json
import os
import pathlib
import platform
import time
import urllib.parse
import urllib.request

NEXUS = os.getenv("BENCH_NEXUS", "http://nexus:8080")
MOCK = os.getenv("BENCH_MOCK", "http://mock:9000")
CLICKHOUSE = os.getenv("BENCH_CLICKHOUSE", "http://clickhouse:8123")
ADMIN = os.getenv("NEXUS_ADMIN_KEY", "bench-admin-key")
SAMPLES = int(os.getenv("BENCH_SAMPLES", "2000"))
SECONDS = float(os.getenv("BENCH_SECONDS", "10"))
LEVELS = [int(x) for x in os.getenv("BENCH_LEVELS", "1,10,50,100,200").split(",")]
WORKERS = os.getenv("NEXUS_WORKERS", "1")
OUT = pathlib.Path(__file__).with_name(f"results-{WORKERS}-workers.json")

PAYLOAD = json.dumps({
    "model": "gpt-4o-mini",
    "messages": [{"role": "user", "content": "What is the capital of France?"}],
}).encode()


def percentile(sorted_values, p):
    if not sorted_values:
        return 0.0
    return sorted_values[min(len(sorted_values) - 1, int(len(sorted_values) * p))]


def admin_post(path, body):
    req = urllib.request.Request(
        NEXUS + path, data=json.dumps(body).encode(), method="POST",
        headers={"authorization": f"Bearer {ADMIN}", "content-type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read())


class Conn:
    """Small keep-alive HTTP client, so the test client is not the bottleneck."""

    def __init__(self, base, path, key="", delay_ms=0):
        url = urllib.parse.urlparse(base)
        self.host, self.port = url.hostname, url.port
        head = [f"POST {path} HTTP/1.1", f"host: {url.netloc}",
                "content-type: application/json", f"content-length: {len(PAYLOAD)}"]
        if key:
            head.append(f"authorization: Bearer {key}")
        if delay_ms:
            head.append(f"x-mock-delay-ms: {delay_ms}")
        self.request = ("\r\n".join(head) + "\r\n\r\n").encode() + PAYLOAD
        self.reader = self.writer = None

    async def send(self):
        """Returns (status, seconds)."""
        start = time.perf_counter()
        if self.writer is None:
            self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        self.writer.write(self.request)
        head = await self.reader.readuntil(b"\r\n\r\n")
        lines = head.decode("latin-1").lower().split("\r\n")
        length = next(int(l.split(":", 1)[1]) for l in lines if l.startswith("content-length:"))
        await self.reader.readexactly(length)
        elapsed = time.perf_counter() - start
        if "connection: close" in lines:
            self.close()
        return int(lines[0].split()[1]), elapsed

    def close(self):
        if self.writer:
            self.writer.close()
        self.reader = self.writer = None


async def run_load(make_conn, clients, seconds):
    latencies, errors = [], {}
    stop = time.perf_counter() + seconds

    async def worker(i):
        conn = make_conn(i)
        while time.perf_counter() < stop:
            try:
                status, elapsed = await asyncio.wait_for(conn.send(), 60)
                if status == 200:
                    latencies.append(elapsed)
                else:
                    errors[str(status)] = errors.get(str(status), 0) + 1
            except Exception as exc:
                name = type(exc).__name__
                errors[name] = errors.get(name, 0) + 1
                conn.close()
        conn.close()

    start = time.perf_counter()
    await asyncio.gather(*(worker(i) for i in range(clients)))
    took = time.perf_counter() - start
    latencies.sort()
    return {"clients": clients, "ok": len(latencies), "errors": errors,
            "rps": round(len(latencies) / took, 1),
            "p50_ms": round(percentile(latencies, .50) * 1000, 2),
            "p95_ms": round(percentile(latencies, .95) * 1000, 2),
            "p99_ms": round(percentile(latencies, .99) * 1000, 2)}


def show(row):
    errors = f"  errors {row['errors']}" if row["errors"] else ""
    print(f"  {row['clients']:>4} clients  {row['rps']:>8.1f} req/s   "
          f"P50 {row['p50_ms']:>8.2f} ms   P95 {row['p95_ms']:>8.2f} ms{errors}", flush=True)


async def count_postgres():
    import asyncpg
    dsn = os.environ["DATABASE_URL"].replace("+asyncpg", "")
    conn = await asyncpg.connect(dsn)
    try:
        return await conn.fetchval("select count(*) from usage_events where status_code = 200")
    finally:
        await conn.close()


def count_clickhouse():
    query = urllib.parse.quote("select count() from nexus.usage_events where status_code = 200")
    req = urllib.request.Request(f"{CLICKHOUSE}/?query={query}", headers={
        "X-ClickHouse-User": "nexus", "X-ClickHouse-Key": "nexus"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return int(resp.read())


async def main():
    keys = [admin_post("/admin/keys", {
        "user_id": f"bench-{i}", "user_email": f"bench{i}@example.com",
        "team": "platform", "department": "engineering",
        "rate_limit_per_minute": 1_000_000_000})["key"] for i in range(20)]
    # Same rules as the demo seed, so policy and budget checks do real work.
    admin_post("/admin/policies", {"name": "no-pii-external", "action": "block", "priority": 10,
                                   "match": {"data_classification": "pii"}})
    admin_post("/admin/policies", {"name": "warn-flagship-models", "action": "warn", "priority": 50,
                                   "match": {"model": ["gpt-4o", "claude-opus-4-8"]}})
    admin_post("/admin/budgets", {"scope_type": "department", "scope_value": "engineering",
                                  "monthly_limit_usd": 1_000_000, "hard_block": False})
    admin_post("/admin/budgets", {"scope_type": "department", "scope_value": "marketing",
                                  "monthly_limit_usd": 500, "hard_block": True})

    print(f"\n######## {WORKERS} worker(s) ########")
    path = "/proxy/openai/v1/chat/completions"

    def via_nexus(i, delay=0):
        return Conn(NEXUS, path, keys[i % len(keys)], delay)

    def direct(i):
        return Conn(MOCK, "/v1/chat/completions")

    sent = 0
    a, b = direct(0), via_nexus(0)
    for _ in range(200):  # warm up
        await a.send()
        status, _t = await b.send()
        if status != 200:
            raise SystemExit(f"NEXUS answered {status} during warm-up, stopping")
        sent += 1

    print(f"\n1. Added latency ({SAMPLES} requests each, one at a time)")
    d, n = [], []
    for _ in range(SAMPLES):
        d.append((await a.send())[1])
        status, elapsed = await b.send()
        if status != 200:
            raise SystemExit(f"NEXUS answered {status}, stopping")
        n.append(elapsed)
        sent += 1
    a.close(), b.close()
    d.sort(), n.sort()
    latency = {}
    for name, p in (("p50", .50), ("p95", .95), ("p99", .99)):
        x, y = percentile(d, p) * 1000, percentile(n, p) * 1000
        latency[name] = {"direct_ms": round(x, 2), "nexus_ms": round(y, 2), "added_ms": round(y - x, 2)}
        print(f"  {name.upper()}  direct {x:6.2f} ms   through NEXUS {y:6.2f} ms   added {y - x:6.2f} ms")

    print(f"\n2. Throughput ({SECONDS:.0f}s per row)")
    ceiling = await run_load(direct, 50, min(SECONDS, 5))
    print(f"  test client limit without NEXUS: {ceiling['rps']:.0f} req/s")
    throughput = []
    for level in LEVELS:
        row = await run_load(via_nexus, level, SECONDS)
        sent += row["ok"]
        throughput.append(row)
        show(row)

    print(f"\n3. Slow model, 500 ms per call ({SECONDS:.0f}s per row)")
    slow = []
    for level in (100, 200, 500, 1000):
        row = await run_load(lambda i: via_nexus(i, 500), level, SECONDS)
        sent += row["ok"]
        row["ideal_rps"] = level * 2
        slow.append(row)
        show(row)

    print("\n4. Metering")
    metering = {"succeeded": sent}
    for name, get in (("postgres", count_postgres), ("clickhouse", count_clickhouse)):
        last = -1
        try:
            for _ in range(60):  # writes run in the background, wait until they settle
                now = await get() if name == "postgres" else await asyncio.to_thread(get)
                if now == last:
                    break
                last = now
                await asyncio.sleep(3)
            metering[name] = last
            print(f"  {name:<10} logged {last} of {sent} successful calls ({last / sent:.2%})")
        except Exception as exc:
            print(f"  {name:<10} could not check: {type(exc).__name__}: {exc}")

    OUT.write_text(json.dumps({
        "machine": platform.machine(), "cpus": os.cpu_count(), "workers": int(WORKERS), "latency": latency,
        "client_limit": ceiling, "throughput": throughput, "slow_model": slow,
        "metering": metering}, indent=2))
    clean = [r for r in throughput if not r["errors"]]
    if clean:
        best = max(clean, key=lambda r: r["rps"])
        print(f"\nBest clean result: {best['rps']} req/s at {best['clients']} clients, "
              f"P95 {best['p95_ms']} ms. Saved to {OUT.name}")


if __name__ == "__main__":
    asyncio.run(main())
