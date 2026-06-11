"""Provider registry + pricing.

Cost is computed from the *provider's own usage block* in the response —
measured, not estimated. Pricing tables are data, not code: update
PRICING (or load from DB post-MVP) when providers change rates.

Prices are USD per 1M tokens (input, output).
"""
from dataclasses import dataclass

from nexus.config import get_settings

settings = get_settings()


@dataclass(frozen=True)
class Provider:
    name: str
    base_url: str
    auth_header: str          # header to overwrite with the real credential
    auth_prefix: str          # e.g. "Bearer "
    env_credential: str       # env var holding the real provider key


PROVIDERS: dict[str, Provider] = {
    "openai": Provider(
        name="openai",
        base_url=settings.openai_base_url,
        auth_header="authorization",
        auth_prefix="Bearer ",
        env_credential="OPENAI_API_KEY",
    ),
    "anthropic": Provider(
        name="anthropic",
        base_url=settings.anthropic_base_url,
        auth_header="x-api-key",
        auth_prefix="",
        env_credential="ANTHROPIC_API_KEY",
    ),
}

# (input_per_1m, output_per_1m) in USD. Keep alphabetized within provider.
PRICING: dict[str, tuple[float, float]] = {
    # OpenAI
    "gpt-4o": (2.50, 10.00),
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4.1": (2.00, 8.00),
    "gpt-4.1-mini": (0.40, 1.60),
    "o3": (2.00, 8.00),
    "o4-mini": (1.10, 4.40),
    # Anthropic
    "claude-haiku-4-5": (1.00, 5.00),
    "claude-sonnet-4-6": (3.00, 15.00),
    "claude-opus-4-8": (15.00, 75.00),
}

FALLBACK_PRICE = (5.00, 15.00)  # conservative default for unknown models


def match_price(model: str) -> tuple[float, float]:
    """Exact match first, then longest prefix match (handles dated snapshots
    like 'claude-sonnet-4-6-20251001' or 'gpt-4o-2024-08-06')."""
    if model in PRICING:
        return PRICING[model]
    best = ""
    for known in PRICING:
        if model.startswith(known) and len(known) > len(best):
            best = known
    return PRICING[best] if best else FALLBACK_PRICE


def compute_cost(model: str, input_tokens: int, output_tokens: int) -> float:
    in_price, out_price = match_price(model)
    return (input_tokens * in_price + output_tokens * out_price) / 1_000_000


def extract_usage(provider: str, response_json: dict) -> tuple[str, int, int]:
    """Pull (model, input_tokens, output_tokens) from a provider response."""
    model = response_json.get("model", "unknown")
    usage = response_json.get("usage") or {}
    if provider == "openai":
        return model, usage.get("prompt_tokens", 0), usage.get("completion_tokens", 0)
    if provider == "anthropic":
        return model, usage.get("input_tokens", 0), usage.get("output_tokens", 0)
    return model, 0, 0
