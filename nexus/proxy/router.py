"""NEXUS Meter — the intelligent proxy layer.

Request lifecycle for every AI call:

  1. Resolve identity     (virtual key -> human + org context)
  2. Classify data        (pii / confidential / code / public)
  3. Evaluate policy      (allow / warn / block)
  4. Check rate + budget  (Redis hot path)
  5. Forward upstream     (swap in the real provider credential)
  6. Meter the response   (tokens, cost, latency from provider usage block)
  7. Persist + count      (Postgres event log, Redis spend counters)

Drop-in usage — point any SDK at NEXUS instead of the provider:

  OpenAI:     base_url = "https://nexus.yourco.com/proxy/openai/v1"
  Anthropic:  base_url = "https://nexus.yourco.com/proxy/anthropic"

and use the employee's NEXUS key as the API key. Nothing else changes.
"""
import json
import logging
import os
import time

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.config import get_settings
from nexus.db.database import SessionLocal, get_session
from nexus.db.models import Budget, UsageEvent
from nexus.identity.resolver import Identity, resolve_identity
from nexus.policy.classifier import classify_request
from nexus.policy.engine import evaluate
from nexus.proxy.providers import PROVIDERS, compute_cost, extract_usage
from nexus.spend.counters import check_budgets, check_rate_limit, record_spend

logger = logging.getLogger("nexus.proxy")
settings = get_settings()
router = APIRouter(prefix="/proxy", tags=["proxy"])

_client = httpx.AsyncClient(timeout=settings.upstream_timeout_seconds)

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
}


def _extract_bearer(request: Request, provider_name: str) -> str | None:
    """Pull the caller's NEXUS key from wherever the SDK put it."""
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    if provider_name == "anthropic":
        return request.headers.get("x-api-key")
    return None


async def _log_event(event_kwargs: dict, scopes: list[tuple[str, str]], cost: float) -> None:
    """Persist the usage event and bump spend counters. Runs as a background
    task so metering never adds latency to the caller's hot path."""
    try:
        async with SessionLocal() as session:
            session.add(UsageEvent(**event_kwargs))
            await session.commit()
        await record_spend(scopes, cost)
    except Exception:
        logger.exception("failed to persist usage event")


def _scopes(identity: Identity) -> list[tuple[str, str]]:
    return [
        ("user", identity.user_id),
        ("team", identity.team),
        ("department", identity.department),
    ]


async def _parse_sse_usage(provider: str, raw_body: bytes) -> tuple[str, int, int]:
    """Best-effort usage extraction from a buffered SSE stream.
    OpenAI emits usage on the final chunk when stream_options.include_usage
    is set; Anthropic emits it on message_start / message_delta events."""
    model, input_tokens, output_tokens = "unknown", 0, 0
    for line in raw_body.split(b"\n"):
        if not line.startswith(b"data:"):
            continue
        payload = line[5:].strip()
        if not payload or payload == b"[DONE]":
            continue
        try:
            chunk = json.loads(payload)
        except json.JSONDecodeError:
            continue
        model = chunk.get("model") or chunk.get("message", {}).get("model") or model
        usage = chunk.get("usage") or chunk.get("message", {}).get("usage") or {}
        if provider == "openai" and usage:
            input_tokens = usage.get("prompt_tokens", input_tokens)
            output_tokens = usage.get("completion_tokens", output_tokens)
        elif provider == "anthropic" and usage:
            input_tokens = usage.get("input_tokens", input_tokens) or input_tokens
            output_tokens = usage.get("output_tokens", output_tokens) or output_tokens
    return model, input_tokens, output_tokens


@router.api_route(
    "/{provider_name}/{path:path}",
    methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
)
async def proxy(
    provider_name: str,
    path: str,
    request: Request,
    background: BackgroundTasks,
    session: AsyncSession = Depends(get_session),
) -> Response:
    provider = PROVIDERS.get(provider_name)
    if provider is None:
        return JSONResponse(
            {"error": f"unknown provider '{provider_name}'",
             "supported": sorted(PROVIDERS)},
            status_code=404,
        )

    # ── 1. Identity resolution ───────────────────────────────────────────
    raw_key = _extract_bearer(request, provider_name)
    if not raw_key:
        return JSONResponse({"error": "missing NEXUS key"}, status_code=401)
    identity = await resolve_identity(session, raw_key)
    if identity is None:
        return JSONResponse({"error": "invalid or revoked NEXUS key"}, status_code=401)

    # ── 2. Rate limit (Redis hot path) ───────────────────────────────────
    try:
        if not await check_rate_limit(identity.key_id):
            return JSONResponse({"error": "rate limit exceeded"}, status_code=429)
    except Exception:
        logger.exception("redis unavailable during rate-limit check")
        if not settings.fail_open:
            return JSONResponse({"error": "governance layer unavailable"}, status_code=503)

    # ── 3. Classify outbound data ────────────────────────────────────────
    body_bytes = await request.body()
    body_json: dict = {}
    if body_bytes:
        try:
            body_json = json.loads(body_bytes)
        except json.JSONDecodeError:
            body_json = {}
    classification = classify_request(provider_name, body_json)

    context = {
        "provider": provider_name,
        "model": body_json.get("model", ""),
        "endpoint": f"/{path}",
        "data_classification": classification,
        "user_id": identity.user_id,
        "team": identity.team,
        "department": identity.department,
        "cost_center": identity.cost_center,
        "project": identity.project,
    }

    # ── 4. Policy evaluation ─────────────────────────────────────────────
    decision = await evaluate(session, context)
    warn_header = None
    if decision.action == "block":
        background.add_task(_log_event, {
            **_event_base(identity, context),
            "status_code": 403,
            "policy_action": "block",
            "policy_id": decision.policy_id,
        }, _scopes(identity), 0.0)
        return JSONResponse(
            {"error": "blocked by NEXUS policy",
             "policy": decision.policy_name, "reason": decision.reason},
            status_code=403,
        )
    if decision.action == "warn":
        warn_header = f"policy:{decision.policy_name}"

    # ── 5. Budget enforcement ────────────────────────────────────────────
    budget_warning = None
    try:
        result = await session.execute(select(Budget).where(Budget.active.is_(True)))
        allowed, budget_warning = await check_budgets(
            list(result.scalars()),
            {"user": identity.user_id, "team": identity.team,
             "department": identity.department},
        )
        if not allowed:
            background.add_task(_log_event, {
                **_event_base(identity, context),
                "status_code": 402,
                "policy_action": "block",
                "tags": {"budget_violation": budget_warning},
            }, _scopes(identity), 0.0)
            return JSONResponse(
                {"error": "blocked by NEXUS budget", "detail": budget_warning},
                status_code=402,
            )
    except Exception:
        logger.exception("budget check failed")
        if not settings.fail_open:
            return JSONResponse({"error": "governance layer unavailable"}, status_code=503)

    # ── 6. Forward upstream with the real credential ─────────────────────
    upstream_headers = {
        k: v for k, v in request.headers.items() if k.lower() not in HOP_BY_HOP
    }
    credential = os.getenv(provider.env_credential, "")
    upstream_headers[provider.auth_header] = provider.auth_prefix + credential
    if provider.auth_header != "authorization":
        upstream_headers.pop("authorization", None)  # don't leak the NEXUS key

    started = time.monotonic()
    try:
        upstream = await _client.request(
            request.method,
            f"{provider.base_url}/{path}",
            params=dict(request.query_params),
            content=body_bytes,
            headers=upstream_headers,
        )
    except httpx.RequestError as exc:
        return JSONResponse({"error": f"upstream unreachable: {exc}"}, status_code=502)
    latency_ms = int((time.monotonic() - started) * 1000)

    # ── 7. Meter + log ───────────────────────────────────────────────────
    is_stream = upstream.headers.get("content-type", "").startswith("text/event-stream")
    if is_stream:
        model, input_tokens, output_tokens = await _parse_sse_usage(
            provider_name, upstream.content
        )
    else:
        try:
            model, input_tokens, output_tokens = extract_usage(
                provider_name, upstream.json()
            )
        except (json.JSONDecodeError, ValueError):
            model, input_tokens, output_tokens = context["model"] or "unknown", 0, 0

    cost = compute_cost(model, input_tokens, output_tokens)
    background.add_task(_log_event, {
        **_event_base(identity, context),
        "model": model,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "cost_usd": cost,
        "latency_ms": latency_ms,
        "status_code": upstream.status_code,
        "policy_action": decision.action,
        "policy_id": decision.policy_id,
        "tags": {"budget_warning": budget_warning} if budget_warning else {},
    }, _scopes(identity), cost)

    response_headers = {
        k: v for k, v in upstream.headers.items() if k.lower() not in HOP_BY_HOP
    }
    response_headers["x-nexus-cost-usd"] = f"{cost:.6f}"
    response_headers["x-nexus-classification"] = classification
    if warn_header:
        response_headers["x-nexus-warning"] = warn_header
    if budget_warning:
        response_headers["x-nexus-budget-warning"] = budget_warning

    if is_stream:
        return StreamingResponse(
            iter([upstream.content]),
            status_code=upstream.status_code,
            headers=response_headers,
            media_type="text/event-stream",
        )
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        headers=response_headers,
    )


def _event_base(identity: Identity, context: dict) -> dict:
    return {
        "nexus_key_id": identity.key_id,
        "user_id": identity.user_id,
        "team": identity.team,
        "department": identity.department,
        "cost_center": identity.cost_center,
        "project": identity.project,
        "provider": context["provider"],
        "model": context["model"] or "unknown",
        "endpoint": context["endpoint"],
        "data_classification": context["data_classification"],
    }
