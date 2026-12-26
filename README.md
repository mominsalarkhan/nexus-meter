# NEXUS Meter

The intelligent proxy layer from the NEXUS product vision: every AI API call in
the organization routes through this service and comes out the other side
**identity-resolved, classified, policy-checked, budget-enforced, and metered
to the cent** — with zero changes to client code beyond a base URL.

```
Employee / App ──> NEXUS Meter ──> OpenAI / Anthropic
                      │
                      ├─ Identity resolution   (virtual key -> human + dept)
                      ├─ Data classification   (pii / confidential / code / public)
                      ├─ Policy engine         (allow / warn / block)
                      ├─ Rate limit + budgets  (Redis hot path)
                      ├─ Usage event log       (Postgres system of record)
                      └─ Live event stream     (Kafka -> Flink, optional)
```

## Performance

Load tested in Docker on a MacBook Pro (8 CPUs) against a fake provider, so only
NEXUS is measured. The test client and all databases share the same machine.
Run it yourself: `sh loadtest/run.sh`

| | First version | Now, 1 worker | Now, 4 workers |
|---|---|---|---|
| Peak throughput | 205 req/s | 2,521 req/s | **6,798 req/s** |
| Throughput at 50 clients | 5 req/s, with errors | 2,521 req/s | 6,087 req/s |
| Added latency, P50 | 5.3 ms | **1.0 ms** | 1.3 ms |
| Added latency, P95 | 7.9 ms | 1.9 ms | 3.0 ms |
| 1,000 slow calls at once (500 ms each) | failed at 100 | 1,598 req/s | 1,848 req/s of 2,000 possible |
| Successful calls logged to Postgres | 99.2% | 100% | 100% |
| Successful calls logged to ClickHouse | 54.7% | 100% | 100% of 276,791 |

What was slowing it down, and the fix:

1. **Connection pool deadlock.** Each request held a database connection while
   waiting on the provider, then needed a second one to log the event. Now
   connections are only borrowed for a single lookup.
2. **One write per call.** Events now go to a queue and are saved in batches.
3. **Repeated lookups.** Keys, policies and budgets are cached. A version number
   in Redis clears the cache in every worker when an admin changes something.
4. **Three or more Redis trips per call.** Rate limit, spend and config version
   are now read in one.
5. **HTTP client.** httpx slowed down badly with 200 calls in flight. aiohttp
   does not.
6. **One CPU core.** Set `NEXUS_WORKERS` to run more processes.

## Quick start

```bash
cp .env.example .env          # add your real OPENAI_API_KEY / ANTHROPIC_API_KEY
docker compose up --build
python scripts/seed_demo.py   # issues demo keys, policies, budgets
```

Point any SDK at the proxy and use a NEXUS key instead of a provider key:

```python
# OpenAI SDK
from openai import OpenAI
client = OpenAI(base_url="http://localhost:8080/proxy/openai/v1",
                api_key="nx-...")  # the employee's NEXUS key

# Anthropic SDK
from anthropic import Anthropic
client = Anthropic(base_url="http://localhost:8080/proxy/anthropic",
                   api_key="nx-...")
```

Every response carries metering headers:

```
x-nexus-cost-usd: 0.000482
x-nexus-classification: public
x-nexus-warning: policy:warn-flagship-models     (when a warn rule fires)
x-nexus-budget-warning: department 'eng' is over its monthly budget...
```

## Why virtual keys matter

Employees never hold real provider credentials. They hold **NEXUS keys**
bound to a person, team, department, cost center, and project. The proxy
swaps in the real credential upstream. This closes the canonical enterprise
compliance gap — "AI accessed regulated data under a service account and no
log shows which individual directed it" — at the infrastructure level.

## Admin API (the dashboard's backend)

| Endpoint | Purpose |
|---|---|
| `POST /admin/keys` | Issue a virtual key for an employee |
| `DELETE /admin/keys/{id}` | Revoke a key, effective on its next call |
| `GET /admin/usage/summary?group_by=department` | Spend rollups by dept/team/user/model |
| `GET /admin/usage/events` | Raw audit-trail event log with filters |
| `POST /admin/policies` | Create allow/warn/block rules |
| `POST /admin/budgets` | Set monthly ceilings (soft warn or hard block) |
| `GET /admin/spend/live` | Real-time month-to-date spend from Redis |

Auth: `Authorization: Bearer $NEXUS_ADMIN_KEY`. Interactive docs at `/docs`.

## Policy examples

```json
{"name": "no-pii-external",  "action": "block", "priority": 10,
 "match": {"data_classification": "pii"}}

{"name": "legal-anthropic-only", "action": "block", "priority": 20,
 "match": {"department": "legal", "provider": "openai"}}

{"name": "warn-flagship", "action": "warn", "priority": 50,
 "match": {"model": ["gpt-4o", "claude-opus-4-8"]}}
```

## Live spend stream (Kafka + Flink)

Optional. NEXUS publishes every usage event to Kafka, and a Flink SQL job
([streaming/job.sql](streaming/job.sql)) turns them into live totals.

```
NEXUS ──> nexus.usage ──> Flink ──┬─> nexus.spend.1m      cost per user per minute
                                  └─> nexus.spend.alerts  over $1 in one minute
```

```bash
docker compose -f docker-compose.yml -f docker-compose.streaming.yml up --build
sh streaming/check.sh   # end-to-end test with a fake provider, no API keys
```

- **Why, when budgets already use Redis:** those are monthly totals. This catches
  a runaway script within about a minute, and other systems can read the same
  topic without touching NEXUS.
- **Keyed by user**, so each user's events stay in order in one partition.
- **Event time, not arrival time.** Windows wait 5 seconds for late events.
  Anything later is left out of the live totals but is still in Postgres.
- **Kafka being down never blocks a call.** Events wait in memory and are retried.
- **At least once.** A retry can send an event twice, so live totals can run
  slightly high after a failure. Postgres stays the source of truth.
- **Local setup only:** one Kafka broker and one Flink JobManager. If the
  JobManager restarts, submit the job again.

## Design decisions

- **Fail-open by default** (`NEXUS_FAIL_OPEN=true`): if Redis is down, traffic
  still flows without rate limits and budgets. Set it to `false` for strict
  compliance. Postgres is required to look up keys that are not cached.
- **Metering off the hot path**: events go to an in-memory queue and are saved
  in batches about every 0.2 seconds. A normal shutdown saves everything first;
  a hard crash can lose the events still in the queue.
- **Measured cost, not estimated**: token counts come from the provider's own
  `usage` block, including for streamed responses (SSE usage extraction).
- **Prompts are inspected, never stored**: classification happens in memory;
  only the label lands in the event log. Storing bodies is an explicit
  opt-in decision for Phase 2 compliance mode.

## Dashboards

- `/dashboard`: React engineering view with live spend, events, budget alerts
  and unusual key activity
- `/finance`: React finance view with AI cost, return on spend and PDF export

## Tests

```bash
pytest tests/test_core.py tests/test_hot_path.py -v   # no database needed
sh loadtest/run.sh                                    # load test + integration tests
```

## What's next

- Single sign-on and roles for the admin API
- Smarter data classification than the current pattern matching
