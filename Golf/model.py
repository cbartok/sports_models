"""
PGA Tour Outright Winner Probability & Fair-Odds Model (v2).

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
  3. Course-Aware Adjustments (v2 — Turf Fit + Per-Course SG-Profile Ridge):
     - Turf / Grass Fit (Empirical Bayes, k = 150 rounds): pools each player's strictly
       prior residual SG across Bermuda, Bentgrass, Poa Annua, and Links/Fescue venues.
       Unknown/new venues gracefully fall back to 0.00 adjustment.
     - Per-Course SG-Profile Fit (Ridge, lambda = 500): for recurring venues with >= 100
       prior player-rounds, learns shrunk venue weights on (SG:OTT, SG:APP, SG:ARG, SG:Putt)
       to capture course-specific skill demands. Unseen venues gracefully fall back to 0.00.
  4. Exact 4-Round Outright Win Probability:
     - Uses 160-point Gaussian numerical integration with empirically measured PGA Tour
       round std (sigma_round = 2.83) for exact, zero-noise outright win probabilities.
     - Compares against live FanDuel outright odds for EV %, Power-Devigged Market %,
       and Quarter-Kelly bankroll sizing.
"""

from __future__ import annotations

import csv
import math
import os
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import numpy as np
from scipy.stats import norm

from data_sources import (
    fetch_espn_current_pga_event,
    fetch_pgatour_live_odds,
    fetch_pgatour_sg_splits,
    load_historical_events,
    normalize_event_name,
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
ZERO_ROUND_PRIOR_PGA = -2.5
PRIOR_ROUNDS = 14.0
PROVEN_ROUNDS = 40.0
SIGMA_ROUND = 2.83
SIGMA_TOURNEY = 0.0
KELLY_FRACTION = 0.25
MAX_KELLY_BET = 0.03

# v2 Course-Aware Hyperparameters (validated strictly zero-lookahead on 2025 Val & 2026 Holdout)
TURF_PRIOR_K = 150.0
COURSE_RIDGE_LAMBDA = 500.0
COURSE_MIN_ROUNDS = 100
HISTORICAL_SG_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "historical_sg_splits.csv")

# Primary green surface / turf archetype for recurring PGA Tour venues
VENUE_TURF: dict[str, str] = {
    # Poa Annua / West Coast
    "farmers insurance open": "poa",
    "att pebble beach proam": "poa",
    "the genesis invitational": "poa",
    "procore championship": "poa",
    "fortinet championship": "poa",
    "rbc canadian open": "poa",
    "us open": "poa",
    # Bermuda / Southeast / Florida / Hawaii / Desert / Bahamas
    "hero world challenge": "bermuda",
    "the sentry": "bermuda",
    "sentry tournament of champions": "bermuda",
    "sony open in hawaii": "bermuda",
    "the american express": "bermuda",
    "wm phoenix open": "bermuda",
    "waste management phoenix open": "bermuda",
    "cognizant classic in the palm beaches": "bermuda",
    "cognizant classic": "bermuda",
    "the honda classic": "bermuda",
    "arnold palmer invitational": "bermuda",
    "puerto rico open": "bermuda",
    "the players championship": "bermuda",
    "valspar championship": "bermuda",
    "texas childrens houston open": "bermuda",
    "cadence bank houston open": "bermuda",
    "valero texas open": "bermuda",
    "rbc heritage": "bermuda",
    "corales puntacana championship": "bermuda",
    "myrtle beach classic": "bermuda",
    "oneflight myrtle beach classic": "bermuda",
    "wyndham championship": "bermuda",
    "fedex st jude championship": "bermuda",
    "tour championship": "bermuda",
    "sanderson farms championship": "bermuda",
    "the rsm classic": "bermuda",
    "butterfield bermuda championship": "bermuda",
    "world wide technology championship": "bermuda",
    "mexico open": "bermuda",
    "mexico open at vidanta": "bermuda",
    "mexico open at vidantaworld": "bermuda",
    # Bentgrass / Northeast / Midwest / Masters
    "masters tournament": "bent",
    "the cj cup byron nelson": "bent",
    "att byron nelson": "bent",
    "wells fargo championship": "bent",
    "truist championship": "bent",
    "pga championship": "bent",
    "charles schwab challenge": "bent",
    "the memorial tournament pres by workday": "bent",
    "the memorial tournament pres by nationwide": "bent",
    "travelers championship": "bent",
    "rocket mortgage classic": "bent",
    "rocket classic": "bent",
    "john deere classic": "bent",
    "isco championship": "bent",
    "barbasol championship": "bent",
    "3m open": "bent",
    "bmw championship": "bent",
    "shriners childrens open": "bent",
    "black desert championship": "bent",
    "zozo championship": "bent",
    "baycurrent classic": "bent",
    # Links / Fescue
    "genesis scottish open": "links",
    "the open": "links",
}


def get_venue_turf(event_key: str) -> str | None:
    """Look up primary turf archetype for a normalized tournament key (None if unknown)."""
    if not event_key:
        return None
    if event_key in VENUE_TURF:
        return VENUE_TURF[event_key]
    for k, v in VENUE_TURF.items():
        if k in event_key or event_key in k:
            return v
    return None


def load_prior_sg_profiles(csv_path: str = HISTORICAL_SG_CSV) -> dict[tuple[str, int], np.ndarray]:
    """
    Load historical season-level 4-component Strokes Gained splits (OTT, APP, ARG, Putt)
    and build strictly prior-season profiles keyed by (norm_name, target_year).

    For any target_year Y, uses ONLY completed seasons Y-1, Y-2, Y-3
    (weights 0.60, 0.28, 0.12 scaled by rounds played, lightly shrunk toward 0).
    """
    if not os.path.exists(csv_path):
        return {}

    by_player: dict[str, dict[int, tuple[np.ndarray, float]]] = defaultdict(dict)
    with open(csv_path, encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                nm = row["norm_name"].strip()
                yr = int(row["season"])
                rds = max(1.0, float(row.get("rounds") or 40.0))
                vec = np.array(
                    [
                        float(row["sg_ott"]),
                        float(row["sg_app"]),
                        float(row["sg_arg"]),
                        float(row["sg_putt"]),
                    ],
                    dtype=float,
                )
            except (KeyError, ValueError):
                continue
            by_player[nm][yr] = (vec, rds)

    max_yr = max((max(yrs.keys()) for yrs in by_player.values()), default=datetime.now().year)
    prior_map: dict[tuple[str, int], np.ndarray] = {}
    decay_weights = ((1, 0.60), (2, 0.28), (3, 0.12))

    for target_yr in range(2020, max_yr + 3):
        for nm, yr_dict in by_player.items():
            num = np.zeros(4, dtype=float)
            den = 0.0
            for lag, w in decay_weights:
                py = target_yr - lag
                if py in yr_dict:
                    v, rds = yr_dict[py]
                    wt = w * min(rds, 80.0)
                    num += wt * v
                    den += wt
            if den > 0.0:
                prior_map[(nm, target_yr)] = num / (den + 15.0)
    return prior_map


@dataclass
class RatingState:
    """Chronological player rating & course-fit state across PGA, DPWT, and KFT."""

    tour_offsets: dict[str, float]
    player_rounds: dict[str, list[float]]  # norm_name -> list of field-strength-adj SG
    player_last_tour: dict[str, str]       # norm_name -> most recent tour played
    pga_anchor: float = 0.0                # rolling PGA Tour mean to keep 0.00 centered
    turf_hist: dict[tuple[str, str], list[float]] = field(default_factory=lambda: defaultdict(list))
    venue_sg_X: dict[str, list[np.ndarray]] = field(default_factory=lambda: defaultdict(list))
    venue_sg_y: dict[str, list[float]] = field(default_factory=lambda: defaultdict(list))
    prior_sg_map: dict[tuple[str, int], np.ndarray] = field(default_factory=dict)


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
        debut_prior = ZERO_ROUND_PRIOR_PGA if tour == "pga" else prior_val
        return debut_prior, debut_prior, debut_prior, 0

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


def fit_venue_sg_weights(
    event_key: str,
    state: RatingState,
    ridge_lambda: float = COURSE_RIDGE_LAMBDA,
    min_rounds: int = COURSE_MIN_ROUNDS,
) -> np.ndarray:
    """
    Fit Ridge-regularized 4-component SG weights (OTT, APP, ARG, Putt) for a recurring venue.
    Returns zero vector for unseen venues or venues with fewer than `min_rounds` prior player-rounds.
    """
    if not event_key:
        return np.zeros(4, dtype=float)
    y_list = state.venue_sg_y.get(event_key)
    if not y_list or len(y_list) < min_rounds:
        return np.zeros(4, dtype=float)
    X = np.asarray(state.venue_sg_X[event_key], dtype=float)
    y = np.asarray(y_list, dtype=float)
    return np.linalg.solve(X.T @ X + ridge_lambda * np.eye(4), X.T @ y)


def estimate_course_adjustments(
    norm_names: list[str],
    event_key: str,
    event_year: int,
    state: RatingState,
    live_sg_splits: dict[str, dict[str, float]] | None = None,
    turf_k: float = TURF_PRIOR_K,
    ridge_lambda: float = COURSE_RIDGE_LAMBDA,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    Compute per-player v2 course adjustments (SG/round) for a tournament field:
      1. Turf / Grass Fit (Empirical Bayes shrunk residual SG on the venue's grass archetype)
      2. Per-Course SG-Profile Fit (Ridge-regularized OTT/APP/ARG/Putt venue weights)

    For unseen venues, venue SG weights default cleanly to 0; if turf is also unknown,
    total course adjustment is 0.00 (falls back seamlessly to baseline skill).
    Returns: (total_course_adj, turf_adj, sg_profile_adj)
    """
    n = len(norm_names)
    turf = get_venue_turf(event_key)
    turf_adj = np.zeros(n, dtype=float)
    if turf:
        for i, nm in enumerate(norm_names):
            h = state.turf_hist.get((nm, turf))
            if h:
                turf_adj[i] = float(sum(h)) / (len(h) + turf_k)

    venue_w = fit_venue_sg_weights(event_key, state, ridge_lambda=ridge_lambda)
    sg_adj = np.zeros(n, dtype=float)
    if np.any(venue_w != 0.0):
        for i, nm in enumerate(norm_names):
            prior_vec = state.prior_sg_map.get((nm, event_year))
            live_vec = None
            if live_sg_splits:
                sp = live_sg_splits.get(nm, {})
                if all(sp.get(k) is not None for k in ("sg_ott", "sg_app", "sg_arg", "sg_putt")):
                    live_vec = np.array(
                        [sp["sg_ott"], sp["sg_app"], sp["sg_arg"], sp["sg_putt"]],
                        dtype=float,
                    )
            if prior_vec is not None and live_vec is not None:
                vec = 0.5 * prior_vec + 0.5 * live_vec
            elif prior_vec is not None:
                vec = prior_vec
            elif live_vec is not None:
                vec = live_vec
            else:
                continue
            sg_adj[i] = float(np.dot(vec, venue_w))

    return turf_adj + sg_adj, turf_adj, sg_adj


def update_state_with_event(
    state: RatingState,
    ev: dict[str, Any],
    pre_mus: list[float],
) -> None:
    """Update chronological rating & course-fit state with a completed tournament's rounds."""
    tour = ev["tour"]
    yr = ev["year"]
    ek = ev.get("event_key") or normalize_event_name(ev.get("name", ""))
    turf = get_venue_turf(ek) if tour == "pga" else None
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

    for idx, p in enumerate(players):
        nm = p.get("norm_name") or p["id"]
        state.player_last_tour[nm] = tour
        prior_vec = state.prior_sg_map.get((nm, yr)) if tour == "pga" else None
        for ri, sc in enumerate(p["rounds"]):
            if ri in r_means:
                adj_sg = (r_means[ri] - sc) + field_strength
                state.player_rounds[nm].append(adj_sg)
                if tour == "pga":
                    res_sg = adj_sg - pre_mus[idx]
                    if turf:
                        state.turf_hist[(nm, turf)].append(res_sg)
                    if prior_vec is not None and ek:
                        state.venue_sg_X[ek].append(prior_vec)
                        state.venue_sg_y[ek].append(res_sg)


def build_rating_state(events: list[dict[str, Any]]) -> RatingState:
    """Build current player ratings & course-fit state chronologically from historical multi-tour events."""
    offsets = measure_tour_offsets(events)
    prior_sg_map = load_prior_sg_profiles()
    state = RatingState(
        tour_offsets=offsets,
        player_rounds=defaultdict(list),
        player_last_tour={},
        pga_anchor=0.0,
        prior_sg_map=prior_sg_map,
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
    event_key: str = "",
    event_year: int | None = None,
) -> tuple[list[dict[str, Any]], float]:
    """
    Project win probabilities, fair odds, EV %, and Quarter-Kelly % for a tournament field
    incorporating v2 Turf Fit + Per-Course SG-Profile Ridge adjustments.
    Returns (sorted_player_projections, market_hold_pct).
    """
    if not field_players:
        return [], 0.0

    yr = event_year or datetime.now().year
    norm_names = [fp["norm_name"] for fp in field_players]
    course_adj, turf_adj, sg_fit_adj = estimate_course_adjustments(
        norm_names=norm_names,
        event_key=event_key,
        event_year=yr,
        state=state,
        live_sg_splits=sg_splits,
    )

    # Estimate baseline skills + apply course-fit adjustment
    skills = []
    for idx, fp in enumerate(field_players):
        nm = fp["norm_name"]
        exp_sg, long_sg, form_sg, n_rds = estimate_player_skill(nm, state, default_tour="pga")
        # Re-center cleanly relative to PGA Tour anchor (0.00 = Tour avg)
        base_sg = exp_sg - state.pga_anchor
        adj_exp_sg = base_sg + float(course_adj[idx])
        skills.append((adj_exp_sg, long_sg - state.pga_anchor, form_sg - state.pga_anchor, n_rds))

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
                "course_adj": round(float(course_adj[idx]), 3),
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
                "live_status": fp.get("status"),
                "live_pos": fp.get("pos"),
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
    ek = normalize_event_name(tname)
    ev_yr = int(espn_ev["date"][:4]) if espn_ev and espn_ev.get("date") else datetime.now().year
    field = (espn_ev or {}).get("field") or [
        {"name": v["name"], "norm_name": k} for k, v in pga_odds["odds_by_norm_name"].items()
    ]

    projs, hold_pct = project_tournament_field(
        field,
        state,
        pga_odds["odds_by_norm_name"],
        sg_splits,
        event_key=ek,
        event_year=ev_yr,
    )

    turf = get_venue_turf(ek) or "unknown"
    print(f"\n=== {tname} (Turf: {turf} | {len(projs)} players | {pga_odds['book']} Hold: {hold_pct:.1f}%) ===")
    print(
        f"{'Player':<24} | {'ExpSG':>6} | {'CrsAdj':>6} | {'Form':>6} | {'Win%':>6} | {'Fair':>6} | "
        f"{pga_odds['book']:>7} | {'Devig%':>6} | {'EV%':>7}"
    )
    print("-" * 100)
    for p in projs[:25]:
        dv = f"{100*p['market_devig_prob']:5.1f}%" if p["market_devig_prob"] is not None else "   n/a"
        ev_s = f"{p['ev_pct']:+6.1f}%" if p["ev_pct"] is not None else "    n/a"
        print(
            f"{p['name']:<24} | {p['expected_sg']:+6.2f} | {p['course_adj']:+6.2f} | {p['recent_form_sg']:+6.2f} | "
            f"{100*p['model_win_prob']:5.1f}% | {format_american(p['fair_odds']):>6} | "
            f"{format_american(p['book_odds']):>7} | {dv:>6} | {ev_s:>7}"
        )


if __name__ == "__main__":
    main()
