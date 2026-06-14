"""NEXUS SDK — drop-in governed clients for OpenAI and Anthropic.

The whole point: an internal developer should adopt NEXUS without learning
anything about it. They already know the OpenAI / Anthropic SDKs — so these
are those exact clients, pre-pointed at the NEXUS proxy, with a NEXUS key
and optional attribution tags wired in.

    from nexus_sdk import NexusAnthropic

    client = NexusAnthropic(
        nexus_key="nx-...",
        base_url="https://nexus.yourco.com",
        tags={"project": "support-bot", "feature": "summarize"},
    )
    msg = client.messages.create(
        model="claude-sonnet-4-6",
        max_tokens=200,
        messages=[{"role": "user", "content": "hello"}],
    )
    # identity, cost, classification, policy — all handled at the proxy.

Tags become x-nexus-tag-* headers, so per-call cost attribution flows into
the dashboards with zero extra work. Per-request tags can also be passed
inline via extra_headers on any individual call.

These wrappers add no dependency of their own beyond the provider SDK the
developer is already using. If that SDK isn't installed, the matching
class raises a clear ImportError telling them what to `pip install`.
"""
from __future__ import annotations

from typing import Any

__all__ = ["NexusAnthropic", "NexusOpenAI", "tags_to_headers"]
__version__ = "0.1.0"


def tags_to_headers(tags: dict[str, str] | None) -> dict[str, str]:
    """Turn {"project": "x"} into {"x-nexus-tag-project": "x"}."""
    if not tags:
        return {}
    return {f"x-nexus-tag-{k}": str(v) for k, v in tags.items()}


def _normalize_base(base_url: str, provider_path: str) -> str:
    """Build the proxy base URL for a given provider, e.g.
    'https://nexus.co' + 'anthropic' -> 'https://nexus.co/proxy/anthropic'."""
    return f"{base_url.rstrip('/')}/proxy/{provider_path}"


def NexusAnthropic(
    *,
    nexus_key: str,
    base_url: str = "http://localhost:8080",
    tags: dict[str, str] | None = None,
    **kwargs: Any,
):
    """An Anthropic client routed through NEXUS.

    Identical to anthropic.Anthropic — same .messages.create(), streaming,
    everything — but every call is metered, classified, and governed.
    """
    try:
        from anthropic import Anthropic
    except ImportError as exc:  # pragma: no cover
        raise ImportError(
            "NexusAnthropic requires the anthropic SDK. Install it with:\n"
            "    pip install anthropic"
        ) from exc

    default_headers = {**tags_to_headers(tags), **kwargs.pop("default_headers", {})}
    return Anthropic(
        api_key=nexus_key,
        base_url=_normalize_base(base_url, "anthropic"),
        default_headers=default_headers,
        **kwargs,
    )


def NexusOpenAI(
    *,
    nexus_key: str,
    base_url: str = "http://localhost:8080",
    tags: dict[str, str] | None = None,
    **kwargs: Any,
):
    """An OpenAI client routed through NEXUS.

    Identical to openai.OpenAI — same .chat.completions.create(), streaming,
    everything — but every call is metered, classified, and governed.
    """
    try:
        from openai import OpenAI
    except ImportError as exc:  # pragma: no cover
        raise ImportError(
            "NexusOpenAI requires the openai SDK. Install it with:\n"
            "    pip install openai"
        ) from exc

    default_headers = {**tags_to_headers(tags), **kwargs.pop("default_headers", {})}
    # OpenAI SDK appends /chat/completions etc. to base_url, and the proxy
    # forwards /proxy/openai/<path> upstream — so we include the /v1 segment.
    return OpenAI(
        api_key=nexus_key,
        base_url=_normalize_base(base_url, "openai") + "/v1",
        default_headers=default_headers,
        **kwargs,
    )