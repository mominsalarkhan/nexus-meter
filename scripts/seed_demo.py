"""Seed a running NEXUS instance with demo identities, policies, and budgets.

Usage:
    python scripts/seed_demo.py [--base http://localhost:8080] [--admin dev-admin-key]

Then make a call through the proxy with one of the printed keys:

    curl http://localhost:8080/proxy/anthropic/v1/messages \
      -H "x-api-key: <printed-nexus-key>" \
      -H "anthropic-version: 2023-06-01" \
      -H "content-type: application/json" \
      -d '{"model":"claude-haiku-4-5","max_tokens":50,
           "messages":[{"role":"user","content":"hello"}]}'
"""
import argparse
import json
import urllib.request

DEMO_USERS = [
    {"user_id": "u-001", "user_email": "alice@acme.com",
     "team": "platform", "department": "engineering", "cost_center": "CC-100"},
    {"user_id": "u-002", "user_email": "bob@acme.com",
     "team": "support-ai", "department": "customer-support", "cost_center": "CC-210"},
    {"user_id": "u-003", "user_email": "carol@acme.com",
     "team": "growth", "department": "marketing", "cost_center": "CC-330"},
]

DEMO_POLICIES = [
    {"name": "no-pii-external", "action": "block", "priority": 10,
     "description": "PII must never be sent to any external model",
     "match": {"data_classification": "pii"}},
    {"name": "warn-flagship-models", "action": "warn", "priority": 50,
     "description": "Flagship-model usage flagged for cost review",
     "match": {"model": ["gpt-4o", "claude-opus-4-8"]}},
]

DEMO_BUDGETS = [
    {"scope_type": "department", "scope_value": "marketing",
     "monthly_limit_usd": 500.0, "hard_block": True},
    {"scope_type": "department", "scope_value": "engineering",
     "monthly_limit_usd": 5000.0, "hard_block": False},
]


def post(base: str, admin: str, path: str, body: dict) -> dict:
    req = urllib.request.Request(
        f"{base}{path}",
        data=json.dumps(body).encode(),
        headers={"authorization": f"Bearer {admin}",
                 "content-type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        return json.loads(resp.read())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="http://localhost:8080")
    parser.add_argument("--admin", default="dev-admin-key")
    args = parser.parse_args()

    print("== Issuing NEXUS keys ==")
    for user in DEMO_USERS:
        result = post(args.base, args.admin, "/admin/keys", user)
        print(f"  {user['user_email']:<24} {result['key']}")

    print("\n== Creating policies ==")
    for policy in DEMO_POLICIES:
        result = post(args.base, args.admin, "/admin/policies", policy)
        print(f"  {result['name']}")

    print("\n== Creating budgets ==")
    for budget in DEMO_BUDGETS:
        post(args.base, args.admin, "/admin/budgets", budget)
        print(f"  {budget['scope_type']}:{budget['scope_value']} "
              f"${budget['monthly_limit_usd']:,.0f}/mo "
              f"({'hard' if budget['hard_block'] else 'soft'})")

    print("\nDone. Keys above are shown once — save them.")


if __name__ == "__main__":
    main()
