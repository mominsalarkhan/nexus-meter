"""NEXUS Meter — the intelligent proxy layer.

Request lifecycle for every AI call:

  1. Resolve identity     (virtual key -> human + org context)
  2. Classify data        (pii / confidential / code / public)
  3. Evaluate policy      (allow / warn / block)
  4. Check rate + budget  (Redis hot path)
  5. Forward upstream     (swap in the real provider credential)
  6. Meter the response   (tokens, cost, latency from provider usage block)
  7. Persist + count      (Postgres event log, Redis spend counters)

Streaming: when the client requests "stream": true, chunks are relayed to
the caller the moment they arrive from the provider (true pass-through —
no buffering, no added time-to-first-token). Usage data is collected from
the SSE events as they fly past, and the usage event is logged after the
stream completes. For OpenAI, NEXUS injects stream_options.include_usage
so the final chunk always carries token counts.

Drop-in usage — point any SDK at NEXUS instead of the provider:

  OpenAI:     base_url = "https://nexus.yourco.com/proxy/openai/v1"
  Anthropic:  base_url = "https://nexus.yourco.com/proxy/anthropic"

and use the employee's NEXUS key as the API key. Nothing else changes.
"""
import asyncio
import json
import logging
import os
import time
from collections.abc import AsyncIterator

import httpx
from fastapi import APIRouter, BackgroundTasks, Depends, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from nexus.analytics import clickhouse
from nexus.config import get_settings
from nexus.db.database import SessionLocal, get_session
from nexus.db.models import Budget, UsageEvent
from nexus.identity.resolver import Identity, resolve_identity
from nexus.policy.classifier import classify_request
from nexus.policy.engine import evaluate
from nexus.proxy.providers import PROVIDERS, compute_cost, extract_usage
from nexus.shadow import detector as shadow
from nexus.spend.counters import check_budgets, check_rate_limit, record_spend

logger = logging.getLogger("nexus.proxy")
settings = get_settings()
router = APIRouter(prefix="/proxy", tags=["proxy"])

_client = httpx.AsyncClient(timeout=settings.upstream_timeout_seconds)

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host", "content-length",
    # httpx transparently decompresses the upstream body, so the original
    # content-encoding (gzip/br) no longer describes the bytes we forward.
    # Passing it through makes strict clients (the official SDKs) try to
    # decompress plain JSON and fail. Drop it for buffered responses.
    "content-encoding",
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
    """Persist the usage event and bump spend counters — always off the
    caller's hot path (BackgroundTasks for buffered responses, a detached
    asyncio task for streams). Dual-write: Postgres is the system of
    record; ClickHouse gets an analytics copy and its failures are
    swallowed so the audit trail never depends on it."""
    event = None
    try:
        async with SessionLocal() as session:
            event = UsageEvent(**event_kwargs)
            session.add(event)
            await session.commit()
        await record_spend(scopes, cost)
    except Exception:
        logger.exception("failed to persist usage event")
    if event is not None:
        try:
            await asyncio.to_thread(clickhouse.insert_event, {
                **event_kwargs, "id": event.id, "ts": event.ts,
            })
        except Exception:
            logger.warning("clickhouse insert failed (postgres copy is safe)",
                           exc_info=True)


def _scopes(identity: Identity) -> list[tuple[str, str]]:
    return [
        ("user", identity.user_id),
        ("team", identity.team),
        ("department", identity.department),
    ]


class _SSEUsageCollector:
    """Incrementally parses SSE lines as chunks stream past and remembers
    any model / token-usage fields it sees. Handles events that straddle
    chunk boundaries by keeping the trailing partial line in a buffer."""

    def __init__(self, provider: str):
        self.provider = provider
        self.model = "unknown"
        self.input_tokens = 0
        self.output_tokens = 0
        self._buffer = b""

    def feed(self, chunk: bytes) -> None:
        self._buffer += chunk
        while b"\n" in self._buffer:
            line, self._buffer = self._buffer.split(b"\n", 1)
            self._consume_line(line.strip())

    def finish(self) -> None:
        if self._buffer:
            self._consume_line(self._buffer.strip())
            self._buffer = b""

    def _consume_line(self, line: bytes) -> None:
        if not line.startswith(b"data:"):
            return
        payload = line[5:].strip()
        if not payload or payload == b"[DONE]":
            return
        try:
            event = json.loads(payload)
        except json.JSONDecodeError:
            return
        self.model = (
            event.get("model")
            or event.get("message", {}).get("model")
            or self.model
        )
        usage = event.get("usage") or event.get("message", {}).get("usage") or {}
        if not usage:
            return
        if self.provider == "openai":
            self.input_tokens = usage.get("prompt_tokens") or self.input_tokens
            self.output_tokens = usage.get("completion_tokens") or self.output_tokens
        else:  # anthropic
            self.input_tokens = usage.get("input_tokens") or self.input_tokens
            self.output_tokens = usage.get("output_tokens") or self.output_tokens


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

    # ── 1b. Shadow-AI: origin anomaly check ──────────────────────────────
    # Detect a NEXUS key arriving from a never-before-seen source IP once a
    # baseline exists. Best-effort — never blocks traffic, only flags.
    src_ip = shadow.client_ip(
        request.headers, request.client.host if request.client else None
    )
    shadow_flag = None
    try:
        shadow_flag = await shadow.observe(identity.key_id, src_ip)
        if shadow_flag:
            await shadow.push_flag(shadow_flag, {
                "user_id": identity.user_id,
                "team": identity.team,
                "department": identity.department,
            })
    except Exception:
        logger.warning("shadow detection failed", exc_info=True)

    # ── 2. Rate limit (Redis hot path) ───────────────────────────────────
    try:
        if not await check_rate_limit(identity.key_id, identity.rate_limit_per_minute):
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
    wants_stream = bool(body_json.get("stream"))

    # Per-request attribution tags: any x-nexus-tag-* header is captured.
    # e.g. x-nexus-tag-project: chatbot-v2  ->  tags["project"] = "chatbot-v2"
    request_tags = {
        k.lower().removeprefix("x-nexus-tag-"): v
        for k, v in request.headers.items()
        if k.lower().startswith("x-nexus-tag-")
    }
    if shadow_flag:
        request_tags["shadow_origin"] = src_ip

    # OpenAI only reports usage on streams if the client opts in — opt in
    # for them so every streamed call is still metered.
    if wants_stream and provider_name == "openai":
        stream_options = body_json.get("stream_options") or {}
        if not stream_options.get("include_usage"):
            stream_options["include_usage"] = True
            body_json["stream_options"] = stream_options
            body_bytes = json.dumps(body_json).encode()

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

    upstream_request = _client.build_request(
        request.method,
        f"{provider.base_url}/{path}",
        params=dict(request.query_params),
        content=body_bytes,
        headers=upstream_headers,
    )

    started = time.monotonic()
    try:
        upstream = await _client.send(upstream_request, stream=True)
    except httpx.RequestError as exc:
        return JSONResponse({"error": f"upstream unreachable: {exc}"}, status_code=502)
    ttfb_ms = int((time.monotonic() - started) * 1000)  # time to response headers

    nexus_headers = {"x-nexus-classification": classification}
    if warn_header:
        nexus_headers["x-nexus-warning"] = warn_header
    if budget_warning:
        nexus_headers["x-nexus-budget-warning"] = budget_warning
    response_headers = {
        k: v for k, v in upstream.headers.items() if k.lower() not in HOP_BY_HOP
    }
    response_headers.update(nexus_headers)

    is_stream = upstream.headers.get("content-type", "").startswith("text/event-stream")

    # ── 7a. Streaming: relay chunks live, meter as they pass ─────────────
    if is_stream:
        collector = _SSEUsageCollector(provider_name)
        event_base = _event_base(identity, context)
        scopes = _scopes(identity)
        status_code = upstream.status_code

        async def relay() -> AsyncIterator[bytes]:
            try:
                async for chunk in upstream.aiter_bytes():
                    collector.feed(chunk)
                    yield chunk
            finally:
                await upstream.aclose()
                collector.finish()
                cost = compute_cost(
                    collector.model, collector.input_tokens, collector.output_tokens
                )
                # Detached task: never block the final chunk on DB writes.
                asyncio.ensure_future(_log_event({
                    **event_base,
                    "model": collector.model if collector.model != "unknown"
                             else event_base["model"],
                    "input_tokens": collector.input_tokens,
                    "output_tokens": collector.output_tokens,
                    "cost_usd": cost,
                    "latency_ms": int((time.monotonic() - started) * 1000),
                    "status_code": status_code,
                    "policy_action": decision.action,
                    "policy_id": decision.policy_id,
                    "tags": {**request_tags, "stream": True, "ttfb_ms": ttfb_ms,
                             **({"budget_warning": budget_warning}
                                if budget_warning else {})},
                }, scopes, cost))

        # Note: cost can't go in headers here — headers are sent before the
        # stream ends. Streamed costs live in the audit log / admin API.
        return StreamingResponse(
            relay(),
            status_code=status_code,
            headers=response_headers,
            media_type="text/event-stream",
        )

    # ── 7b. Buffered: read fully, meter, respond ─────────────────────────
    try:
        raw = await upstream.aread()
    finally:
        await upstream.aclose()
    latency_ms = int((time.monotonic() - started) * 1000)

    try:
        model, input_tokens, output_tokens = extract_usage(
            provider_name, json.loads(raw)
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
        "tags": {**request_tags,
                 **({"budget_warning": budget_warning} if budget_warning else {})},
    }, _scopes(identity), cost)

    response_headers["x-nexus-cost-usd"] = f"{cost:.6f}"
    return Response(
        content=raw,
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