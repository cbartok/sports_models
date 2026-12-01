"""
Golf Outright Odds, Power Devig, EV & Fractional Kelly Calculator.
"""

from __future__ import annotations

import math


def parse_american_odds(odds: int | float | str | None) -> int | None:
    """Parse an American odds string or number (e.g., '+1600', -110, 'EVEN') into an int."""
    if odds is None:
        return None
    if isinstance(odds, (int, float)):
        if math.isnan(odds):
            return None
        return int(round(odds))
    s = str(odds).strip().upper()
    if not s or s in ("N/A", "NONE", "-", "--"):
        return None
    if s in ("EVEN", "EV", "PK"):
        return 100
    try:
        return int(float(s.replace("+", "")))
    except ValueError:
        return None


def american_to_decimal(american: int | float) -> float:
    if american >= 100:
        return 1.0 + (american / 100.0)
    return 1.0 + (100.0 / abs(american))


def american_to_implied_prob(american: int | float) -> float:
    if american >= 100:
        return 100.0 / (american + 100.0)
    return abs(american) / (abs(american) + 100.0)


def prob_to_american(prob: float) -> int:
    """Convert a win probability (0, 1) to fair American odds."""
    p = max(1e-5, min(1.0 - 1e-5, float(prob)))
    if p >= 0.5:
        return int(round(-100.0 * p / (1.0 - p)))
    return int(round(100.0 * (1.0 - p) / p))


def format_american(american: int | None) -> str:
    if american is None:
        return "N/A"
    return f"+{american}" if american > 0 else str(american)


def market_hold(american_odds_list: list[int]) -> float:
    """Return total market overround/hold as a fraction (e.g., 0.22 = 22% hold)."""
    if not american_odds_list:
        return 0.0
    return sum(american_to_implied_prob(o) for o in american_odds_list) - 1.0


def power_devig(implied_probs: list[float]) -> list[float]:
    """
    Power method devigging: find exponent k >= 1 such that sum(p_i ** k) == 1.
    Handles golf outright longshot bias much better than simple multiplicative normalization.
    """
    if not implied_probs:
        return []
    probs = [max(1e-9, min(0.999999, float(p))) for p in implied_probs]
    total = sum(probs)
    if total <= 1.0:
        return [p / total for p in probs]

    lo, hi = 1.0, 5.0
    for _ in range(60):
        mid = 0.5 * (lo + hi)
        s = sum(p**mid for p in probs)
        if s > 1.0:
            lo = mid
        else:
            hi = mid
    k = 0.5 * (lo + hi)
    devigged = [p**k for p in probs]
    norm_sum = sum(devigged)
    return [p / norm_sum for p in devigged]


def calc_ev(model_prob: float, book_american: int | float) -> float:
    """Expected value per $1 wagered (e.g., +0.15 = +15% EV)."""
    dec = american_to_decimal(book_american)
    return (float(model_prob) * dec) - 1.0


def calc_kelly_fraction(
    model_prob: float,
    book_american: int | float,
    fraction: float = 0.25,
    max_bet: float = 0.03,
) -> float:
    """
    Fractional Kelly stake as a fraction of bankroll (default Quarter-Kelly, capped at 3%).
    Returns 0.0 whenever EV <= 0.
    """
    dec = american_to_decimal(book_american)
    b = dec - 1.0
    if b <= 0:
        return 0.0
    ev = (float(model_prob) * dec) - 1.0
    if ev <= 0:
        return 0.0
    full_kelly = ev / b
    return min(max_bet, max(0.0, fraction * full_kelly))
