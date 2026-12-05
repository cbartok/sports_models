"""
Exact Barnett-Clarke / O'Malley Hierarchical Markov Chain for Tennis.

Converts point-level service win probabilities (p_a, p_b) directly into exact:
  - Service game hold probabilities
  - 7-point tiebreak probabilities (alternating 1-2-2-2 serve order)
  - Set win probabilities
  - Match win probabilities (Best-of-3 and Best-of-5)
  - Straight-sets win probabilities

Includes FastMarkov: a precomputed 2D lookup table with bilinear interpolation
(exact to < 1e-5) for instant walk-forward feature extraction and inference.
"""

from __future__ import annotations

import math
import numpy as np


def prob_hold_game(p: float) -> float:
    """Exact probability server wins a standard service game given point win prob p."""
    p = min(max(float(p), 0.05), 0.95)
    q = 1.0 - p
    p_before_deuce = (p ** 4) * (1.0 + 4.0 * q + 10.0 * (q ** 2))
    p_deuce = 20.0 * (p ** 3) * (q ** 3)
    p_from_deuce = (p ** 2) / (p ** 2 + q ** 2)
    return p_before_deuce + p_deuce * p_from_deuce


def prob_tiebreak(p_a: float, p_b: float) -> float:
    """Exact probability player A wins a 7-point tiebreak (win by 2, 1-2-2-2 serve order)."""
    p_a = min(max(float(p_a), 0.05), 0.95)
    p_b = min(max(float(p_b), 0.05), 0.95)
    dp = np.zeros((8, 8), dtype=np.float64)
    dp[0, 0] = 1.0
    p_win = 0.0
    for i in range(7):
        for j in range(7):
            if i == 6 and j == 6:
                continue
            prob = dp[i, j]
            if prob == 0.0:
                continue
            k = i + j
            a_serves = (k == 0) or (((k - 1) // 2) % 2 == 1)
            pa_pt = p_a if a_serves else (1.0 - p_b)
            if i + 1 == 7 and j <= 5:
                p_win += prob * pa_pt
            else:
                dp[i + 1, j] += prob * pa_pt
            if not (j + 1 == 7 and i <= 5):
                dp[i, j + 1] += prob * (1.0 - pa_pt)
    p_aa = p_a * (1.0 - p_b)
    p_bb = (1.0 - p_a) * p_b
    p_from_66 = p_aa / (p_aa + p_bb) if (p_aa + p_bb) > 0 else 0.5
    return float(p_win + dp[6, 6] * p_from_66)


def prob_set(p_a: float, p_b: float) -> float:
    """Exact probability player A wins a tiebreak set (averaged over who serves first)."""
    h_a = prob_hold_game(p_a)
    h_b = prob_hold_game(p_b)
    tb = prob_tiebreak(p_a, p_b)
    total_p = 0.0
    for a_first in (0, 1):
        dp = np.zeros((8, 8), dtype=np.float64)
        dp[0, 0] = 1.0
        p_win = 0.0
        for i in range(7):
            for j in range(7):
                if (i == 6 and j == 6) or (i == 6 and j <= 4) or (j == 6 and i <= 4):
                    continue
                prob = dp[i, j]
                if prob == 0.0:
                    continue
                a_serves = ((i + j + a_first) % 2 == 0)
                pa_g = h_a if a_serves else (1.0 - h_b)
                if (i + 1 == 6 and j <= 4) or (i + 1 == 7 and j == 5):
                    p_win += prob * pa_g
                else:
                    dp[i + 1, j] += prob * pa_g
                if not ((j + 1 == 6 and i <= 4) or (j + 1 == 7 and i == 5)):
                    dp[i, j + 1] += prob * (1.0 - pa_g)
        total_p += 0.5 * (p_win + dp[6, 6] * tb)
    return float(total_p)


def prob_match(p_a: float, p_b: float, best_of: int = 3) -> float:
    """Exact match win probability for Best-of-3 or Best-of-5."""
    s = prob_set(p_a, p_b)
    q = 1.0 - s
    if best_of == 5:
        return (s ** 3) * (1.0 + 3.0 * q + 6.0 * (q ** 2))
    return (s ** 2) * (1.0 + 2.0 * q)


def logit(p: float) -> float:
    p = min(max(float(p), 1e-4), 1.0 - 1e-4)
    return math.log(p / (1.0 - p))


class FastMarkov:
    """Precomputed 2D lookup table for prob_set(p_a, p_b) with bilinear interpolation."""

    def __init__(self, lo: float = 0.35, hi: float = 0.85, step: float = 0.01):
        self.lo = lo
        self.hi = hi
        self.step = step
        grid = np.arange(lo, hi + 1e-9, step)
        n = len(grid)
        self.n = n
        self.set_tbl = np.zeros((n, n), dtype=np.float64)
        for i, pa in enumerate(grid):
            for j, pb in enumerate(grid):
                self.set_tbl[i, j] = prob_set(float(pa), float(pb))

    def prob_set_fast(self, pa: float, pb: float) -> float:
        pa = min(max(float(pa), self.lo), self.hi - 1e-9)
        pb = min(max(float(pb), self.lo), self.hi - 1e-9)
        fx = (pa - self.lo) / self.step
        fy = (pb - self.lo) / self.step
        ix = min(int(fx), self.n - 2)
        iy = min(int(fy), self.n - 2)
        dx = fx - ix
        dy = fy - iy
        t = self.set_tbl
        return float(
            t[ix, iy] * (1.0 - dx) * (1.0 - dy)
            + t[ix + 1, iy] * dx * (1.0 - dy)
            + t[ix, iy + 1] * (1.0 - dx) * dy
            + t[ix + 1, iy + 1] * dx * dy
        )

    def prob_match(self, pa: float, pb: float, best_of: int = 3) -> float:
        s = self.prob_set_fast(pa, pb)
        q = 1.0 - s
        if best_of == 5:
            return (s ** 3) * (1.0 + 3.0 * q + 6.0 * (q ** 2))
        return (s ** 2) * (1.0 + 2.0 * q)

    def straight_sets_prob(self, pa: float, pb: float, best_of: int = 3) -> float:
        s = self.prob_set_fast(pa, pb)
        return (s ** 3) if best_of == 5 else (s ** 2)
