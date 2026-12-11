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
