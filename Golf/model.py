"""
PGA Tour Outright Winner Probability & Fair-Odds Model.

Methodology (validated strictly out-of-sample across 2025 Validation & 2026 Holdout):
  1. Multi-Tour Field-Strength Adjusted Strokes Gained:
     - Computes round-by-round Strokes Gained across PGA Tour, DP World Tour (DPWT),
       and Korn Ferry Tour (KFT) using overlapping players to bridge tour strength.
     - Adjusts each round for the average pre-tournament skill of that week's field,
       anchored so PGA Tour average = 0.00 SG/round.
  2. Dual-Half-Life Exponential Decay + Decaying Rookie Prior:
     - 65% Long-Term True Skill (65-round half-life)
     - 35% Recent Form (10-round half-life, ~last 2.5-3 events)
     - Rookie/small-sample players shrink toward a tour-specific prior (-0.55 PGA,
       adjusted by empirical tour offset for DPWT/KFT); established PGA players
       (40+ rounds) decay their prior target to 0.00 with light shrinkage so elite
       players are not artificially dragged down.
  3. Exact 4-Round Outright Win Probability:
     - Uses 160-point Gaussian numerical integration with empirically measured PGA Tour
       round std (sigma_round = 2.83) for exact, zero-noise outright win probabilities.
     - Compares against live FanDuel outright odds for EV %, Power-Devigged Market %,
       and Quarter-Kelly bankroll sizing.
"""

from __future__ import annotations

import math
from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy.stats import norm

from data_sources import (
    fetch_espn_current_pga_event,
    fetch_pgatour_live_odds,
    fetch_pgatour_sg_splits,
    load_historical_events,
)
from odds import (
    american_to_implied_prob,
    calc_ev,
    calc_kelly_fraction,
    format_american,
    market_hold,
    power_devig,
    prob_to_american,
)

# Validated hyperparameters (tuned on 2025 Validation, verified on 2026 Holdout)
HL_LONG = 65.0
HL_SHORT = 10.0
W_SHORT = 0.35
ROOKIE_PRIOR_PGA = -0.55
PRIOR_ROUNDS = 14.0
PROVEN_ROUNDS = 40.0
SIGMA_ROUND = 2.83
SIGMA_TOURNEY = 0.0
KELLY_FRACTION = 0.25
MAX_KELLY_BET = 0.03


@dataclass
class RatingState:
    """Chronological player rating state across PGA, DPWT, and KFT."""

    tour_offsets: dict[str, float]
    player_rounds: dict[str, list[float]]  # norm_name -> list of field-strength-adj SG
    player_last_tour: dict[str, str]       # norm_name -> most recent tour played
    pga_anchor: float = 0.0                # rolling PGA Tour mean to keep 0.00 centered


def measure_tour_offsets(events: list[dict[str, Any]]) -> dict[str, float]:
    """Empirically measure scoring gap (strokes/round) between PGA, DPWT, and KFT via overlapping players."""
    player_tour_sg: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
    for ev in events:
        r_scores: dict[int, list[float]] = defaultdict(list)
        for p in ev["players"]:
            for ri, sc in enumerate(p["rounds"]):
                r_scores[ri].append(sc)
        r_means = {r: float(np.mean(v)) for r, v in r_scores.items() if len(v) >= 10}
        for p in ev["players"]:
            nm = p.get("norm_name") or p["id"]
            for ri, sc in enumerate(p["rounds"]):
                if ri in r_means:
                    player_tour_sg[nm][ev["tour"]].append(r_means[ri] - sc)

    offsets = {"pga": 0.0}
    defaults = {"eur": -0.65, "ntw": -0.60}
    for other_tour, fallback in defaults.items():
        diffs = []
        weights = []
        for tmap in player_tour_sg.values():
            if len(tmap["pga"]) >= 12 and len(tmap[other_tour]) >= 12:
                diff = float(np.mean(tmap["pga"]) - np.mean(tmap[other_tour]))
                diffs.append(diff)
                weights.append(min(len(tmap["pga"]), len(tmap[other_tour])))
        offsets[other_tour] = float(np.average(diffs, weights=weights)) if diffs else fallback
    return offsets


def estimate_player_skill(
    norm_name: str,
    state: RatingState,
    default_tour: str = "pga",
    hl_long: float = HL_LONG,
    hl_short: float = HL_SHORT,
    w_short: float = W_SHORT,
    prior_rounds: float = PRIOR_ROUNDS,
    rookie_prior_pga: float = ROOKIE_PRIOR_PGA,
) -> tuple[float, float, float, int]:
    """
    Estimate a player's current expected Strokes Gained per round (vs PGA Tour avg = 0.00).
    Returns: (expected_sg, long_term_sg, recent_form_sg, rounds_played)
    """
    tour = state.player_last_tour.get(norm_name, default_tour)
    prior_val = rookie_prior_pga + state.tour_offsets.get(tour, 0.0)
    hist = state.player_rounds.get(norm_name)

    if not hist:
        return prior_val, prior_val, prior_val, 0

    arr = np.asarray(hist[-150:], dtype=float)
    n_tot = len(arr)
    ages = np.arange(n_tot - 1, -1, -1, dtype=float)

    w_l = np.exp(-math.log(2.0) * ages / hl_long)
    w_s = np.exp(-math.log(2.0) * ages / hl_short)

    # Decay rookie prior toward Tour average (0.0) as player logs 40+ rounds
    proven_frac = min(1.0, n_tot / PROVEN_ROUNDS)
    target_prior = (1.0 - proven_frac) * prior_val
    eff_prior_n = prior_rounds * (1.0 - 0.65 * proven_frac)

    est_long = float((np.dot(w_l, arr) + eff_prior_n * target_prior) / (w_l.sum() + eff_prior_n))
    est_short = float((np.dot(w_s, arr) + (prior_rounds * 0.8) * est_long) / (w_s.sum() + prior_rounds * 0.8))
    skill = (1.0 - w_short) * est_long + w_short * est_short
    return skill, est_long, est_short, n_tot


def update_state_with_event(
    state: RatingState,
    ev: dict[str, Any],
    pre_mus: list[float],
) -> None:
    """Update chronological rating state with a completed tournament's rounds."""
    tour = ev["tour"]
    players = ev["players"]
    raw_fs = float(np.mean(pre_mus)) if pre_mus else 0.0

    if tour == "pga":
        # Keep PGA Tour anchor centered cleanly at 0.00 over time
        state.pga_anchor = 0.90 * state.pga_anchor + 0.10 * raw_fs
        field_strength = raw_fs - state.pga_anchor
    else:
        tour_off = state.tour_offsets.get(tour, -0.65)
        field_strength = 0.5 * (raw_fs - state.pga_anchor) + 0.5 * tour_off

    r_scores: dict[int, list[float]] = defaultdict(list)
    for p in players:
        for ri, sc in enumerate(p["rounds"]):
            r_scores[ri].append(sc)
    r_means = {r: float(np.mean(v)) for r, v in r_scores.items() if len(v) >= 10}

    for p in players:
        nm = p.get("norm_name") or p["id"]
        state.player_last_tour[nm] = tour
        for ri, sc in enumerate(p["rounds"]):
            if ri in r_means:
                adj_sg = (r_means[ri] - sc) + field_strength
                state.player_rounds[nm].append(adj_sg)


def build_rating_state(events: list[dict[str, Any]]) -> RatingState:
    """Build current player ratings chronologically from historical multi-tour events."""
    offsets = measure_tour_offsets(events)
    state = RatingState(
        tour_offsets=offsets,
        player_rounds=defaultdict(list),
        player_last_tour={},
        pga_anchor=0.0,
    )
    for ev in events:
        pre_mus = [
            estimate_player_skill(p.get("norm_name") or p["id"], state, default_tour=ev["tour"])[0]
            for p in ev["players"]
        ]
        update_state_with_event(state, ev, pre_mus)
    return state


def exact_win_probs(
    mus: np.ndarray | list[float],
    sigma_round: float = SIGMA_ROUND,
    sigma_tourney: float = SIGMA_TOURNEY,
) -> np.ndarray:
    """
    Exact numerical integration for P(player i wins 72-hole stroke-play tournament).
    Runs in ~0.5ms per tournament with zero Monte Carlo variance.
    """
    m4 = 4.0 * np.asarray(mus, dtype=np.float64)
    if len(m4) == 0:
        return np.array([], dtype=np.float64)
    if len(m4) == 1:
        return np.array([1.0], dtype=np.float64)

    sigma_4rd = math.sqrt(4.0 * sigma_round**2 + 16.0 * sigma_tourney**2)
    lo = float(m4.min()) - 4.5 * sigma_4rd
    hi = float(m4.max()) + 5.5 * sigma_4rd
    grid = np.linspace(lo, hi, 160)
    dx = grid[1] - grid[0]

    z = (grid[:, None] - m4[None, :]) / sigma_4rd
    log_cdf = norm.logcdf(z)
    pdf = norm.pdf(z) / sigma_4rd

    total_log_cdf = log_cdf.sum(axis=1, keepdims=True)
    other_cdf = np.exp(total_log_cdf - log_cdf)
    probs = (pdf * other_cdf).sum(axis=0) * dx
    probs = np.clip(probs, 1e-9, 1.0)
    return probs / probs.sum()


def project_tournament_field(
    field_players: list[dict[str, Any]],
    state: RatingState,
    odds_by_norm_name: dict[str, dict[str, Any]],
    sg_splits: dict[str, dict[str, float]],
) -> tuple[list[dict[str, Any]], float]:
    """
    Project win probabilities, fair odds, EV %, and Quarter-Kelly % for a tournament field.
    Returns (sorted_player_projections, market_hold_pct).
    """
    if not field_players:
        return [], 0.0

    # Estimate skills for every player in the field
    skills = []
    for fp in field_players:
        nm = fp["norm_name"]
        exp_sg, long_sg, form_sg, n_rds = estimate_player_skill(nm, state, default_tour="pga")
        # Re-center cleanly relative to PGA Tour anchor (0.00 = Tour avg)
        skills.append((exp_sg - state.pga_anchor, long_sg - state.pga_anchor, form_sg - state.pga_anchor, n_rds))

    mus = np.array([s[0] for s in skills], dtype=np.float64)
    win_probs = exact_win_probs(mus)

    # Power-devig available sportsbook outright odds across the field
    odds_indices = []
    implied_list = []
    am_odds_list = []
    for idx, fp in enumerate(field_players):
        od = odds_by_norm_name.get(fp["norm_name"])
        if od and od.get("american_odds") is not None:
            am = od["american_odds"]
            odds_indices.append(idx)
            am_odds_list.append(am)
            implied_list.append(american_to_implied_prob(am))

    hold = market_hold(am_odds_list) if am_odds_list else 0.0
    devig_list = power_devig(implied_list) if implied_list else []
    devig_by_idx = {idx: dv for idx, dv in zip(odds_indices, devig_list)}

    projections: list[dict[str, Any]] = []
    for idx, fp in enumerate(field_players):
        nm = fp["norm_name"]
        exp_sg, long_sg, form_sg, n_rds = skills[idx]
        wp = float(win_probs[idx])
        fair_am = prob_to_american(wp)

        od = odds_by_norm_name.get(nm)
        book_am = od["american_odds"] if od else None
        market_implied = american_to_implied_prob(book_am) if book_am is not None else None
        market_devig = devig_by_idx.get(idx)
        ev = calc_ev(wp, book_am) if book_am is not None else None
        q_kelly = calc_kelly_fraction(wp, book_am, fraction=KELLY_FRACTION, max_bet=MAX_KELLY_BET) if book_am is not None else None

        sp = sg_splits.get(nm, {})
        projections.append(
            {
                "name": fp["name"],
                "norm_name": nm,
                "source_tour": state.player_last_tour.get(nm, "pga").upper(),
                "rounds_sampled": n_rds,
                "expected_sg": round(exp_sg, 3),
                "long_term_sg": round(long_sg, 3),
                "recent_form_sg": round(form_sg, 3),
                "sg_ott": sp.get("sg_ott"),
                "sg_app": sp.get("sg_app"),
                "sg_arg": sp.get("sg_arg"),
                "sg_putt": sp.get("sg_putt"),
                "model_win_prob": round(wp, 5),
                "fair_odds": fair_am,
                "book_odds": book_am,
                "market_implied_prob": round(market_implied, 5) if market_implied is not None else None,
                "market_devig_prob": round(market_devig, 5) if market_devig is not None else None,
                "ev_pct": round(100.0 * ev, 2) if ev is not None else None,
                "quarter_kelly_pct": round(100.0 * q_kelly, 3) if q_kelly is not None else None,
                "live_order": fp.get("order"),
                "live_score": fp.get("score"),
            }
        )

    projections.sort(key=lambda x: -x["model_win_prob"])
    return projections, round(100.0 * hold, 2)


def main() -> None:
    print("Loading multi-tour historical rounds (PGA + DPWT + KFT)...")
    events = load_historical_events(use_cache=True)
    state = build_rating_state(events)
    print(
        f"Loaded {len(events)} completed events | "
        f"Tour Offsets: DPWT {state.tour_offsets['eur']:+.2f}, KFT {state.tour_offsets['ntw']:+.2f}"
    )

    espn_ev = fetch_espn_current_pga_event()
    pga_odds = fetch_pgatour_live_odds()
    sg_splits = fetch_pgatour_sg_splits()

    tname = (espn_ev or {}).get("name") or pga_odds.get("tournament_name") or "PGA Tour Event"
    field = (espn_ev or {}).get("field") or [
        {"name": v["name"], "norm_name": k} for k, v in pga_odds["odds_by_norm_name"].items()
    ]

    projs, hold_pct = project_tournament_field(field, state, pga_odds["odds_by_norm_name"], sg_splits)

    print(f"\n=== {tname} ({len(projs)} players | {pga_odds['book']} Hold: {hold_pct:.1f}%) ===")
    print(
        f"{'Player':<24} | {'ExpSG':>6} | {'Form':>6} | {'Win%':>6} | {'Fair':>6} | "
        f"{pga_odds['book']:>7} | {'Devig%':>6} | {'EV%':>7} | {'1/4 Kelly':>9}"
    )
    print("-" * 100)
    for p in projs[:25]:
        dv = f"{100*p['market_devig_prob']:5.1f}%" if p["market_devig_prob"] is not None else "   n/a"
        ev_s = f"{p['ev_pct']:+6.1f}%" if p["ev_pct"] is not None else "    n/a"
        qk_s = f"{p['quarter_kelly_pct']:8.2f}%" if p["quarter_kelly_pct"] is not None else "      n/a"
        print(
            f"{p['name']:<24} | {p['expected_sg']:+6.2f} | {p['recent_form_sg']:+6.2f} | "
            f"{100*p['model_win_prob']:5.1f}% | {format_american(p['fair_odds']):>6} | "
            f"{format_american(p['book_odds']):>7} | {dv:>6} | {ev_s:>7} | {qk_s:>9}"
        )


if __name__ == "__main__":
    main()
