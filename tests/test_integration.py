"""Integration tests — run against the live NEXUS stack.

These exercise the real HTTP surface end-to-end: key issuance, identity
resolution, PII blocking, audit logging, and key revocation. No provider
credits are spent — every governed path is exercised without a successful
upstream call (blocks and auth failures never reach the provider).

Run inside the container (stack must be up):

    docker compose exec nexus pytest tests/test_integration.py -v

The admin key is read from NEXUS_ADMIN_KEY, which the container already has.
"""
import os
import time
import uuid

import httpx
import pytest

BASE = os.getenv("NEXUS_TEST_BASE", "http://localhost:8080")
ADMIN_KEY = os.getenv("NEXUS_ADMIN_KEY", "dev-admin-key")
ADMIN_HEADERS = {"authorization": f"Bearer {ADMIN_KEY}"}


@pytest.fixture(scope="module")
def client():
    with httpx.Client(base_url=BASE, timeout=30) as c:
        yield c


@pytest.fixture(scope="module")
def test_key(client):
    """Issue a throwaway NEXUS key for this test run."""
    unique = uuid.uuid4().hex[:8]
    resp = client.post("/admin/keys", headers=ADMIN_HEADERS, json={
        "user_id": f"test-{unique}",
        "user_email": f"test-{unique}@test.local",
        "team": "qa",
        "department": "testing",
    })
    assert resp.status_code == 200, resp.text
    data = resp.json()
    return {"id": data["id"], "key": data["key"], "user_id": f"test-{unique}"}


# ── Health & admin auth ──────────────────────────────────────────────────

def test_health(client):
    resp = client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


def test_admin_requires_auth(client):
    assert client.get("/admin/usage/events").status_code == 401
    assert client.get(
        "/admin/usage/events", headers={"authorization": "Bearer wrong-key"}
    ).status_code == 401


# ── Identity resolution ──────────────────────────────────────────────────

def test_proxy_rejects_missing_key(client):
    resp = client.post("/proxy/anthropic/v1/messages", json={"model": "x"})
    assert resp.status_code == 401
    assert "missing" in resp.json()["error"]


def test_proxy_rejects_invalid_key(client):
    resp = client.post(
        "/proxy/anthropic/v1/messages",
        headers={"x-api-key": "nx-not-a-real-key"},
        json={"model": "x"},
    )
    assert resp.status_code == 401
    assert "invalid" in resp.json()["error"]


def test_unknown_provider_404(client, test_key):
    resp = client.post(
        "/proxy/totally-fake-provider/v1/things",
        headers={"x-api-key": test_key["key"]},
    )
    assert resp.status_code == 404
    assert "anthropic" in resp.json()["supported"]


# ── Policy enforcement (the headline feature) ────────────────────────────

def test_pii_is_blocked_before_leaving(client, test_key):
    resp = client.post(
        "/proxy/anthropic/v1/messages",
        headers={
            "x-api-key": test_key["key"],
            "anthropic-version": "2023-06-01",
        },
        json={
            "model": "claude-haiku-4-5",
            "max_tokens": 10,
            "messages": [
                {"role": "user", "content": "my SSN is 123-45-6789, hold it"}
            ],
        },
    )
    assert resp.status_code == 403, resp.text
    body = resp.json()
    assert body["error"] == "blocked by NEXUS policy"
    assert body["policy"] == "no-pii-external"


def test_block_lands_in_audit_log_with_identity(client, test_key):
    # The block above is logged via a background task; give it a beat.
    deadline = time.time() + 5
    events = []
    while time.time() < deadline:
        resp = client.get(
            "/admin/usage/events",
            headers=ADMIN_HEADERS,
            params={"user_id": test_key["user_id"], "policy_action": "block"},
        )
        assert resp.status_code == 200
        events = resp.json()["events"]
        if events:
            break
        time.sleep(0.25)
    assert events, "blocked call never appeared in the audit log"
    event = events[0]
    assert event["data_classification"] == "pii"
    assert event["status_code"] == 403
    assert event["team"] == "qa"
    assert event["department"] == "testing"


# ── Admin surface ────────────────────────────────────────────────────────

def test_policies_listed(client):
    resp = client.get("/admin/policies", headers=ADMIN_HEADERS)
    assert resp.status_code == 200
    names = {p["name"] for p in resp.json()["policies"]}
    assert "no-pii-external" in names


def test_usage_summary_groups(client):
    for group in ["department", "team", "user", "model"]:
        resp = client.get(
            "/admin/usage/summary",
            headers=ADMIN_HEADERS,
            params={"group_by": group},
        )
        assert resp.status_code == 200
        assert resp.json()["group_by"] == group


def test_live_spend_readable(client, test_key):
    resp = client.get(
        "/admin/spend/live",
        headers=ADMIN_HEADERS,
        params={"scope_type": "user", "scope_value": test_key["user_id"]},
    )
    assert resp.status_code == 200
    assert resp.json()["month_to_date_usd"] >= 0


# ── Revocation (runs last: kills the test key) ───────────────────────────

def test_revoked_key_stops_working(client, test_key):
    resp = client.delete(f"/admin/keys/{test_key['id']}", headers=ADMIN_HEADERS)
    assert resp.status_code == 200

    resp = client.post(
        "/proxy/anthropic/v1/messages",
        headers={"x-api-key": test_key["key"]},
        json={"model": "claude-haiku-4-5", "max_tokens": 5,
              "messages": [{"role": "user", "content": "hi"}]},
    )
    assert resp.status_code == 401
    assert "invalid or revoked" in resp.json()["error"]