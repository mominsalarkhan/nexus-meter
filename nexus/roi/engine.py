"""ROI engine — translating AI spend into business value.

Two complementary models, both deliberately transparent about their inputs
so a finance reviewer can see exactly what's assumed:

  1. Outcome value (precise).
     Calls tagged with x-nexus-tag-outcome=<name> are counted per outcome.
     Each outcome has a configured dollar value (value of the thing the AI
     produced, e.g. a resolved ticket worth $8 of analyst time). ROI is
     (outcomes x value) - cost. Only tagged calls contribute, so this never
     invents value — untagged traffic shows as "unattributed".

  2. Baseline savings (broad).
     A blunt-but-useful estimate: each successful AI call is assumed to
     displace some minutes of human work at a loaded labor rate. Savings =
     calls x (minutes/60) x hourly_rate - cost. The assumptions are returned
     alongside the number so nobody mistakes it for measured fact.

Config lives in Redis (set via the admin API) so finance can tune values
without a redeploy. Sensible defaults ship in code.
"""
import json
from dataclasses import dataclass

from nexus.spend.counters import get_redis

# ── Defaults (override via admin API → stored in Redis) ──────────────────
DEFAULT_OUTCOME_VALUES = {
    "ticket-resolved": 8.00,      # analyst minutes saved per resolved ticket
    "doc-summarized": 2.50,
    "code-reviewed": 12.00,
    "lead-qualified": 5.00,
}
DEFAULT_BASELINE = {
    "minutes_saved_per_call": 6.0,   # assumed human time displaced per call
    "hourly_rate_usd": 60.0,         # loaded labor cost
}

OUTCOME_VALUES_KEY = "roi:outcome_values"
BASELINE_KEY = "roi:baseline"


@dataclass
class OutcomeLine:
    outcome: str
    count: int
    unit_value: float
    gross_value: float


async def get_outcome_values() -> dict[str, float]:
    r = get_redis()
    raw = await r.get(OUTCOME_VALUES_KEY)
    if raw:
        try:
            return {k: float(v) for k, v in json.loads(raw).items()}
        except (json.JSONDecodeError, ValueError, TypeError):
            pass
    return dict(DEFAULT_OUTCOME_VALUES)


async def set_outcome_value(outcome: str, value: float) -> dict[str, float]:
    values = await get_outcome_values()
    values[outcome] = value
    await get_redis().set(OUTCOME_VALUES_KEY, json.dumps(values))
    return values


async def get_baseline() -> dict:
    r = get_redis()
    raw = await r.get(BASELINE_KEY)
    if raw:
        try:
            data = json.loads(raw)
            return {
                "minutes_saved_per_call": float(data["minutes_saved_per_call"]),
                "hourly_rate_usd": float(data["hourly_rate_usd"]),
            }
        except (json.JSONDecodeError, ValueError, KeyError, TypeError):
            pass
    return dict(DEFAULT_BASELINE)


async def set_baseline(minutes_saved_per_call: float, hourly_rate_usd: float) -> dict:
    data = {
        "minutes_saved_per_call": minutes_saved_per_call,
        "hourly_rate_usd": hourly_rate_usd,
    }
    await get_redis().set(BASELINE_KEY, json.dumps(data))
    return data


def compute_outcome_roi(
    outcome_counts: dict[str, int], values: dict[str, float], total_cost: float
) -> dict:
    """outcome_counts: {outcome_name: number_of_calls_tagged_with_it}."""
    lines: list[OutcomeLine] = []
    gross = 0.0
    attributed_calls = 0
    for outcome, count in sorted(outcome_counts.items(), key=lambda x: -x[1]):
        unit = values.get(outcome, 0.0)
        line_value = count * unit
        gross += line_value
        attributed_calls += count
        lines.append(OutcomeLine(outcome, count, unit, round(line_value, 2)))
    net = gross - total_cost
    roi_x = (gross / total_cost) if total_cost > 0 else None
    return {
        "model": "outcome-value",
        "lines": [vars(l) for l in lines],
        "gross_value_usd": round(gross, 2),
        "cost_usd": round(total_cost, 4),
        "net_value_usd": round(net, 2),
        "roi_multiple": round(roi_x, 1) if roi_x is not None else None,
        "attributed_calls": attributed_calls,
        "note": "Only calls tagged with an outcome contribute. Untagged calls "
                "are excluded, so this is a floor, not an estimate.",
    }


def compute_baseline_roi(total_calls: int, total_cost: float, baseline: dict) -> dict:
    hours_saved = total_calls * (baseline["minutes_saved_per_call"] / 60.0)
    gross = hours_saved * baseline["hourly_rate_usd"]
    net = gross - total_cost
    roi_x = (gross / total_cost) if total_cost > 0 else None
    return {
        "model": "baseline-savings",
        "total_calls": total_calls,
        "hours_saved": round(hours_saved, 1),
        "gross_value_usd": round(gross, 2),
        "cost_usd": round(total_cost, 4),
        "net_value_usd": round(net, 2),
        "roi_multiple": round(roi_x, 1) if roi_x is not None else None,
        "assumptions": baseline,
        "note": "Estimate. Assumes every call displaces the configured minutes "
                "of human work at the loaded hourly rate — tune to your reality.",
    }