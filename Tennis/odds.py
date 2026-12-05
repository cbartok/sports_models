"""
Tennis Moneyline Odds, Power Devig, EV & Fractional Kelly Calculator.
"""

from __future__ import annotations

import math


def parse_american_odds(odds: int | float | str | None) -> int | None:
    """Parse an American odds string or number (e.g., '-145', '+125', 'EVEN') into an int."""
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
    """Convert a win probability in (0, 1) to fair American odds."""
    p = max(1e-4, min(1.0 - 1e-4, float(prob)))
    if p >= 0.5:
        return int(round(-100.0 * p / (1.0 - p)))
    return int(round(100.0 * (1.0 - p) / p))


def format_american(american: int | None) -> str:
    if american is None:
        return "N/A"
    return f"+{american}" if american > 0 else str(american)


def power_devig_pair(ml_a: int | None, ml_b: int | None) -> tuple[float | None, float | None]:
    """Power-method devig for a 2-way moneyline market."""
    if ml_a is None or ml_b is None:
        return None, None
    pa = american_to_implied_prob(ml_a)
    pb = american_to_implied_prob(ml_b)
    total = pa + pb
    if total <= 1.0:
        return pa / total, pb / total
    lo, hi = 1.0, 5.0
    for _ in range(50):
        mid = 0.5 * (lo + hi)
        if (pa ** mid + pb ** mid) > 1.0:
            lo = mid
        else:
            hi = mid
    k = 0.5 * (lo + hi)
    da, db = pa ** k, pb ** k
    s = da + db
    return da / s, db / s


def calc_ev(model_prob: float, book_american: int | float) -> float:
    """Expected value per $1 wagered (e.g., +0.06 = +6% EV)."""
    dec = american_to_decimal(book_american)
    return (float(model_prob) * dec) - 1.0


def calc_kelly_fraction(
    model_prob: float,
    book_american: int | float,
    fraction: float = 0.25,
    max_bet: float = 0.03,
) -> float:
    """Fractional Kelly stake as a fraction of bankroll (default Quarter-Kelly, capped at 3%)."""
    dec = american_to_decimal(book_american)
    b = dec - 1.0
    if b <= 0:
        return 0.0
    ev = (float(model_prob) * dec) - 1.0
    if ev <= 0:
        return 0.0
    return min(max_bet, max(0.0, fraction * (ev / b)))
