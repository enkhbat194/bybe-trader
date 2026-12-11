# SPDX-License-Identifier: LGPL-3.0-or-later
"""Conservative paper-only authorization helpers for AI portfolio decisions."""
from decimal import Decimal
import math

DECISION_TTL = 300
PERMIT_TTL = 30


def decimal_value(value):
    number = Decimal(str(value))
    if not number.is_finite() or number < 0:
        raise ValueError("Invalid nonnegative finite value")
    return number


def valid_evaluation(note, description, timestamp, now, max_age):
    try:
        score = float(note)
        age = float(now) - float(timestamp)
        return (not isinstance(note, (str, bool)) and math.isfinite(score)
                and -1 <= score <= 1 and 0 <= age <= max_age
                and float(timestamp) > 0 and isinstance(description, str)
                and bool(description.strip())
                and not description.strip().lower().startswith(("error", "no valid data", "no data")))
    except (ValueError, TypeError, OverflowError):
        return False


def actual_weights(values):
    checked = {asset: decimal_value(value) for asset, value in values.items()}
    total = sum(checked.values(), Decimal(0))
    if total <= 0:
        raise ValueError("Portfolio has no verified value")
    return {asset: float(value * 100 / total) for asset, value in checked.items()}


def validate_targets(rows, allowed_assets, reference):
    """Accept complete absolute percentages, never normalize bad AI output."""
    allowed = set(allowed_assets)
    targets = {}
    for row in rows:
        asset = row.asset
        if asset not in allowed or asset in targets:
            raise ValueError("Unknown or duplicate allocation asset")
        weight = decimal_value(row.percentage)
        if weight > 100 or (row.action == "remove" and weight != 0):
            raise ValueError("Invalid allocation percentage")
        targets[asset] = weight
    if set(targets) != allowed or reference not in targets:
        raise ValueError("Incomplete allocation")
    if sum(targets.values(), Decimal(0)) != Decimal(100):
        raise ValueError("Allocation must total exactly 100 percent")
    return targets


def same_holdings(before, after):
    # Exact decimal strings are supplied by the caller; prices are intentionally
    # excluded because they move independently of holdings.
    return before == after


async def run_validated_pipeline(state, signal_agent, risk_agent, allocation_agent, ai_service):
    """A failed or absent stage never authorizes the next stage."""
    signal = await signal_agent.execute(state, ai_service)
    if not isinstance(signal, dict) or not signal.get("signal_synthesis"):
        raise ValueError("Signal stage incomplete")
    risk_state = dict(state, **signal)
    risk = await risk_agent.execute(risk_state, ai_service)
    if not isinstance(risk, dict) or not risk.get("risk_output"):
        raise ValueError("Risk stage incomplete")
    allocation = await allocation_agent.execute(dict(risk_state, **risk), ai_service)
    if not isinstance(allocation, dict) or not allocation.get("distribution_output"):
        raise ValueError("Allocation stage incomplete")
    return allocation["distribution_output"], risk["risk_output"]


def enforce_risk(targets, risk, reference):
    if risk.metrics.overall_risk_level == "critical":
        raise ValueError("Critical risk: automatic rebalancing refused")
    reserve = decimal_value(risk.min_cash_reserve)
    if reserve > 1 or targets[reference] < reserve * 100:
        raise ValueError("Cash reserve below validated risk minimum")
    caps = risk.max_allocation_per_asset or {}
    for asset, weight in targets.items():
        if asset == reference:
            continue
        if asset not in caps:
            raise ValueError("Missing risk cap for " + asset)
        cap = decimal_value(caps[asset])
        if cap > 100 or weight > cap:
            raise ValueError("Target exceeds risk cap")


def strategy_freshness_budget(global_data, crypto_data, now):
    """Seconds until the oldest required evaluation expires; missing data fails closed."""
    budgets = []
    try:
        if not global_data or not crypto_data:
            raise ValueError("Missing strategy snapshot")
        groups = [(global_data, 36 * 3600)]
        groups.extend((data, 2 * 3600) for data in crypto_data.values())
        for group, limit in groups:
            if not group:
                raise ValueError("Empty strategy group")
            for entries in group.values():
                if not entries:
                    raise ValueError("Empty strategy entries")
                for entry in entries:
                    stamp = entry["source_time"]
                    if not valid_evaluation(entry["eval_note"], entry["description"], stamp, now, limit):
                        raise ValueError("Invalid or stale strategy evaluation")
                    budgets.append(limit - (float(now) - float(stamp)))
        if not budgets or min(budgets) <= 0:
            raise ValueError("Strategy freshness budget exhausted")
        return min(budgets)
    except (KeyError, TypeError, AttributeError, OverflowError) as exc:
        raise ValueError("Malformed strategy snapshot") from exc
