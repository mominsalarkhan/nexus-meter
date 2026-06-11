# NEXUS Meter — Sprint 1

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
                      └─ Usage event log       (Postgres system of record)
```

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
| `DELETE /admin/keys/{id}` | Revoke a key instantly |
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

## Design decisions

- **Fail-open by default** (`NEXUS_FAIL_OPEN=true`): if Redis or Postgres is
  down, traffic still flows. Governance should never be the outage. Flip to
  `false` for strict-compliance deployments (Phase 2 regulated verticals).
- **Metering off the hot path**: usage logging and spend counting run as
  background tasks; the caller pays zero added latency for governance.
- **Measured cost, not estimated**: token counts come from the provider's own
  `usage` block, including for streamed responses (SSE usage extraction).
- **Prompts are inspected, never stored**: classification happens in memory;
  only the label lands in the event log. Storing bodies is an explicit
  opt-in decision for Phase 2 compliance mode.

## Tests

```bash
pip install -r requirements.txt
pytest tests/ -v          # pure-logic tests, no DB/Redis needed
```

## Sprint 1 → what's next (per the 90-day plan)

- **Sprint 2**: ClickHouse analytics sink, richer NLP classifier, SDK wrapper
  for header-injection tagging
- **Sprint 3**: React engineering dashboard, Slack/email budget alerts,
  first shadow-AI detection module (unapproved-origin flagging)
- **Sprint 4**: CFO dashboard, ROI mapping to ticket/CRM data, PDF monthly
  reports, compliance-ready audit export
