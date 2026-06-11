"""Unit tests for NEXUS pure-logic modules — no DB or Redis required.

Run:  pytest tests/ -v
"""
from nexus.policy.classifier import classify_request, classify_text
from nexus.policy.engine import _matches
from nexus.proxy.providers import compute_cost, extract_usage, match_price


# ── Data classification ──────────────────────────────────────────────────

def test_classifies_ssn_as_pii():
    assert classify_text("Customer SSN is 123-45-6789") == "pii"


def test_classifies_email_as_pii():
    assert classify_text("Contact jane.doe@acme.com about the order") == "pii"


def test_classifies_confidential_markers():
    assert classify_text("This term sheet is CONFIDENTIAL") == "confidential"


def test_classifies_code():
    assert classify_text("def handler(event):\n    return event") == "code"


def test_classifies_public():
    assert classify_text("What is the capital of France?") == "public"


def test_pii_outranks_code():
    text = "def f():\n  email = 'a@b.com'"
    assert classify_text(text) == "pii"


def test_classifies_openai_request_body():
    body = {"messages": [{"role": "user", "content": "SSN 123-45-6789 please"}]}
    assert classify_request("openai", body) == "pii"


def test_classifies_anthropic_multimodal_body():
    body = {
        "system": "You are helpful.",
        "messages": [{"role": "user", "content": [
            {"type": "text", "text": "summarize this CONFIDENTIAL memo"}
        ]}],
    }
    assert classify_request("anthropic", body) == "confidential"


# ── Policy matching ──────────────────────────────────────────────────────

CTX = {"provider": "openai", "data_classification": "pii", "department": "sales"}


def test_policy_exact_match():
    assert _matches({"data_classification": "pii"}, CTX)


def test_policy_multi_field_all_must_match():
    assert _matches({"data_classification": "pii", "provider": "openai"}, CTX)
    assert not _matches({"data_classification": "pii", "provider": "anthropic"}, CTX)


def test_policy_list_means_any_of():
    assert _matches({"department": ["sales", "marketing"]}, CTX)
    assert not _matches({"department": ["legal"]}, CTX)


def test_policy_star_means_present():
    assert _matches({"department": "*"}, CTX)
    assert not _matches({"project": "*"}, CTX)


# ── Pricing & metering ───────────────────────────────────────────────────

def test_exact_price_match():
    assert match_price("gpt-4o") == (2.50, 10.00)


def test_prefix_price_match_for_dated_snapshots():
    assert match_price("claude-sonnet-4-6-20251001") == (3.00, 15.00)


def test_unknown_model_uses_fallback():
    assert match_price("totally-new-model") == (5.00, 15.00)


def test_cost_computation():
    # 1M in + 1M out on gpt-4o-mini = $0.15 + $0.60
    assert abs(compute_cost("gpt-4o-mini", 1_000_000, 1_000_000) - 0.75) < 1e-9


def test_extract_usage_openai():
    resp = {"model": "gpt-4o", "usage": {"prompt_tokens": 10, "completion_tokens": 20}}
    assert extract_usage("openai", resp) == ("gpt-4o", 10, 20)


def test_extract_usage_anthropic():
    resp = {"model": "claude-sonnet-4-6",
            "usage": {"input_tokens": 7, "output_tokens": 13}}
    assert extract_usage("anthropic", resp) == ("claude-sonnet-4-6", 7, 13)
