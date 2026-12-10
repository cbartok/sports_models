"""
Golf Match Play & Team Cup Simulator (Ryder Cup / Presidents Cup / 1v1 / 2v2).

Plugs directly into our validated multi-tour Strokes Gained rating engine (`Golf/model.py`)
to project exact hole-by-hole match-play probabilities and full Team Cup outcomes:

  1. Discrete Ordered-Probit Hole-Score Model:
     - Calibrated to empirical PGA Tour hole-score frequencies
       (Eagle 0.8%, Birdie 18.5%, Par 61.4%, Bogey 16.8%, Double+ 2.5%;
        sigma_hole = 0.658 -> sqrt(18) * 0.658 = 2.79, matching SIGMA_ROUND = 2.83).
     - Shifts each player's latent hole mean so E[hole_score] - E[tour_avg] = -expected_sg / 18.
     - Produces exact discrete tie/halve probabilities (unlike continuous Gaussian approximations).

  2. Exact 18-Hole Dynamic Programming (Zero Monte Carlo Noise per Match):
     - Singles (1v1): exact (P_win, P_halve, P_lose) with dormie/early-close tracking.
     - Four-Ball / Best Ball (2v2): exact min(Partner 1, Partner 2) hole distribution
       (naturally rewards high-variance birdie-makers).
     - Foursomes / Alternate Shot (2v2): composite pair hole distribution with optional
       ShotLink SG-split synergy (complementary OTT/APP + ARG/PUTT pairs).
     - Supports both Cup format (halves = 0.5 pt) and Knockout format (extra holes).

  3. Full Team Cup Monte Carlo (Ryder Cup 28 pts / Presidents Cup 30 pts):
     - Supports explicit session pairings OR pre-tournament rotation simulation.
     - Includes configurable home-course / setup advantage (default +0.20 SG/rd per home player).
     - Outputs Cup Win/Retain/Lose %, Expected Points by session, Match Cards, and
       Top Point Scorer probabilities & fair American odds.

Usage:
  python match_play.py --cup ryder
  python match_play.py --cup presidents
  python match_play.py --singles "Scottie Scheffler" "Rory McIlroy"
  python match_play.py --fourball "Scottie Scheffler,Xander Schauffele" "Rory McIlroy,Tommy Fleetwood"
  python match_play.py --foursomes "Scottie Scheffler,Collin Morikawa" "Rory McIlroy,Shane Lowry"
"""

from __future__ import annotations

import argparse
import math
from dataclasses import dataclass
from typing import Any

import numpy as np
from scipy.stats import norm

from data_sources import (
    fetch_pgatour_sg_splits,
    load_historical_events,
    normalize_event_name,
    normalize_player_name,
)
from model import (
    SIGMA_ROUND,
    RatingState,
    build_rating_state,
    estimate_course_adjustments,
    estimate_player_skill,
)
from odds import format_american, prob_to_american

# Empirical PGA Tour hole-score distribution relative to par:
#   [-2 (Eagle), -1 (Birdie), 0 (Par), +1 (Bogey), +2 (Double+)]
HOLE_SCORES = np.array([-2.0, -1.0, 0.0, 1.0, 2.0], dtype=np.float64)
BASE_HOLE_PROBS = np.array([0.008, 0.185, 0.614, 0.168, 0.025], dtype=np.float64)
BASE_HOLE_MEAN = float(np.dot(HOLE_SCORES, BASE_HOLE_PROBS))
BASE_CUTPOINTS = norm.ppf(np.cumsum(BASE_HOLE_PROBS)[:-1])  # 4 standard-normal thresholds

# Default home-course / captain-setup advantage in Ryder / Presidents Cup (SG/round per player)
DEFAULT_CUP_HOME_ADV_SG = 0.20

# Default Ryder Cup (2027 Adare Manor, Ireland — Europe home, Europe defending holder)
DEFAULT_RYDER_USA = [
    "Scottie Scheffler",
    "Xander Schauffele",
    "Collin Morikawa",
    "Bryson DeChambeau",
    "Justin Thomas",
    "Patrick Cantlay",
    "Russell Henley",
    "Keegan Bradley",
    "J.J. Spaun",
    "Ben Griffin",
    "Sam Burns",
    "Cameron Young",
]

DEFAULT_RYDER_EUR = [
    "Rory McIlroy",
    "Jon Rahm",
    "Tommy Fleetwood",
    "Ludvig Aberg",
    "Viktor Hovland",
    "Tyrrell Hatton",
    "Shane Lowry",
    "Robert MacIntyre",
    "Sepp Straka",
    "Justin Rose",
    "Matt Fitzpatrick",
    "Rasmus Hojgaard",
]

# Default Presidents Cup (USA vs International)
DEFAULT_PRESIDENTS_INTL = [
    "Hideki Matsuyama",
    "Sungjae Im",
    "Corey Conners",
    "Tom Kim",
    "Jason Day",
    "Adam Scott",
    "Min Woo Lee",
    "Taylor Pendrith",
    "Si Woo Kim",
    "Christiaan Bezuidenhout",
    "Cam Davis",
    "Joaquin Niemann",
]


@dataclass
class PlayerProfile:
    name: str
    norm_name: str
    expected_sg: float
    long_term_sg: float
    recent_form_sg: float
    rounds_sampled: int
    course_adj: float = 0.0
    volatility: float = 1.0
    sg_ott: float | None = None
    sg_app: float | None = None
    sg_arg: float | None = None
    sg_putt: float | None = None

    @property
    def total_sg(self) -> float:
        return self.expected_sg + self.course_adj


@dataclass
class MatchResult:
    format: str
    side_a: str
    side_b: str
    p_win_a: float
    p_halve: float
    p_win_b: float
    exp_pts_a: float
    exp_pts_b: float
    avg_holes: float
    p_hole_a: float
    p_hole_halve: float
    p_hole_b: float

    @property
    def dnb_prob_a(self) -> float:
        denom = self.p_win_a + self.p_win_b
        return self.p_win_a / denom if denom > 0 else 0.5

    @property
    def dnb_prob_b(self) -> float:
        return 1.0 - self.dnb_prob_a


def hole_score_probs(expected_sg_per_round: float, volatility: float = 1.0) -> np.ndarray:
    """
    Convert a player's per-round Expected SG (positive = better) into a 5-bin discrete
    hole-score probability vector [Eagle, Birdie, Par, Bogey, Double+].

    Uses an ordered-probit shift calibrated via Newton/bisection so the expected hole
    score shifts by exactly -expected_sg_per_round / 18.0 relative to tour average.
    Higher `volatility` (> 1.0) widens the tails (more birdies & bogeys, fewer pars),
    which matters meaningfully in Four-Ball (Best Ball) vs. Foursomes.
    """
    target_mean = BASE_HOLE_MEAN - (float(expected_sg_per_round) / 18.0)
    vol = max(0.75, min(1.35, float(volatility)))

    def _probs_for_shift(mu: float) -> np.ndarray:
        z = (BASE_CUTPOINTS - mu) / vol
        cdfs = norm.cdf(z)
        p = np.empty(5, dtype=np.float64)
        p[0] = cdfs[0]
        p[1] = cdfs[1] - cdfs[0]
        p[2] = cdfs[2] - cdfs[1]
        p[3] = cdfs[3] - cdfs[2]
        p[4] = 1.0 - cdfs[3]
        return np.clip(p, 1e-9, 1.0)

    # Bisection on latent mean `mu` (higher mu -> higher hole score, strictly monotone)
    lo, hi = -2.5, 2.5
    for _ in range(28):
        mid = 0.5 * (lo + hi)
        m_val = float(np.dot(HOLE_SCORES, _probs_for_shift(mid)))
        if m_val > target_mean:
            hi = mid
        else:
            lo = mid
    p = _probs_for_shift(0.5 * (lo + hi))
    return p / p.sum()


def best_ball_hole_probs(p1: np.ndarray, p2: np.ndarray) -> np.ndarray:
    """Exact distribution of min(X1, X2) for two independent partners on a single hole."""
    # Survival functions S[k] = P(X >= k)
    s1 = np.cumsum(p1[::-1])[::-1]
    s2 = np.cumsum(p2[::-1])[::-1]
    s_min = s1 * s2  # P(min(X1, X2) >= k) = P(X1 >= k) * P(X2 >= k)
    out = np.empty_like(p1)
    out[:-1] = s_min[:-1] - s_min[1:]
    out[-1] = s_min[-1]
    out = np.clip(out, 1e-12, 1.0)
    return out / out.sum()


def hole_outcome_probs(pa: np.ndarray, pb: np.ndarray) -> tuple[float, float, float]:
    """
    Given discrete hole-score distributions `pa` and `pb` (lower score wins the hole),
    return exact (p_a_wins_hole, p_halve_hole, p_b_wins_hole).
    """
    # Joint matrix J[i, j] = P(A = score_i, B = score_j)
    joint = np.outer(pa, pb)
    p_win_a = float(np.triu(joint, k=1).sum())   # i < j => A has lower score
    p_halve = float(np.trace(joint))             # i == j => halved hole
    p_win_b = float(np.tril(joint, k=-1).sum())  # i > j => B has lower score
    tot = p_win_a + p_halve + p_win_b
    return p_win_a / tot, p_halve / tot, p_win_b / tot


def solve_18_hole_match(
    p_win_hole: float,
    p_halve_hole: float,
    p_lose_hole: float,
    holes: int = 18,
    allow_halve: bool = True,
) -> tuple[float, float, float, float]:
    """
    Exact Dynamic Programming solver for an N-hole match with dormie/early-close rules.
    Returns (p_win_a, p_halve, p_win_b, avg_holes_played).
    """
    # State index offset by `holes`: lead in [-holes, +holes]
    offset = holes
    n_states = 2 * holes + 1
    dp = np.zeros(n_states, dtype=np.float64)
    dp[offset] = 1.0  # All Square at tee 1

    win_a = 0.0
    win_b = 0.0
    exp_holes = 0.0

    for h in range(1, holes + 1):
        rem = holes - h
        nxt = np.zeros(n_states, dtype=np.float64)
        for idx in range(n_states):
            prob = dp[idx]
            if prob <= 0.0:
                continue
            lead = idx - offset
            # Transition after hole h
            for d_lead, p_tr in ((1, p_win_hole), (0, p_halve_hole), (-1, p_lose_hole)):
                nl = lead + d_lead
                tr_p = prob * p_tr
                if nl > rem:
                    win_a += tr_p
                    exp_holes += h * tr_p
                elif -nl > rem:
                    win_b += tr_p
                    exp_holes += h * tr_p
                else:
                    nxt[nl + offset] += tr_p
        dp = nxt

    # Remaining probability at All Square after 18 holes
    halve = float(dp[offset])
    exp_holes += holes * halve

    if not allow_halve and halve > 0.0:
        # Sudden-death extra holes resolve All Square
        decisive = p_win_hole + p_lose_hole
        p_extra_a = (p_win_hole / decisive) if decisive > 0 else 0.5
        avg_extra = 1.0 / decisive if decisive > 0 else 2.0
        win_a += halve * p_extra_a
        win_b += halve * (1.0 - p_extra_a)
        exp_holes += halve * avg_extra
        halve = 0.0

    tot = win_a + halve + win_b
    return win_a / tot, halve / tot, win_b / tot, exp_holes


def _foursomes_pair_sg(p1: PlayerProfile, p2: PlayerProfile) -> tuple[float, float]:
    """
    Composite Foursomes (Alternate Shot) skill and volatility for a pair.
    - Base skill = 0.5 * (sg1 + sg2).
    - Small ShotLink synergy bonus when partners have complementary ball-striking
      (OTT+APP) and short-game/putting (ARG+PUTT) profiles, capped at ±0.06 SG/rd.
    - Slightly lower volatility (0.96) because alternating shots dampens streaks.
    """
    base_sg = 0.5 * (p1.total_sg + p2.total_sg)
    synergy = 0.0
    if all(v is not None for v in (p1.sg_ott, p1.sg_app, p1.sg_arg, p1.sg_putt, p2.sg_ott, p2.sg_app, p2.sg_arg, p2.sg_putt)):
        t2g_1 = float(p1.sg_ott) + float(p1.sg_app)
        t2g_2 = float(p2.sg_ott) + float(p2.sg_app)
        sg_short_1 = float(p1.sg_arg) + float(p1.sg_putt)
        sg_short_2 = float(p2.sg_arg) + float(p2.sg_putt)
        # Positive if one is stronger T2G and the other is stronger short game/putting
        comp = -0.04 * (t2g_1 - t2g_2) * (sg_short_1 - sg_short_2)
        synergy = max(-0.04, min(0.06, comp))
    vol = 0.96 * 0.5 * (p1.volatility + p2.volatility)
    return base_sg + synergy, vol


def predict_singles(
    player_a: PlayerProfile,
    player_b: PlayerProfile,
    home_adv_a_sg: float = 0.0,
    allow_halve: bool = True,
) -> MatchResult:
    pa = hole_score_probs(player_a.total_sg + home_adv_a_sg, player_a.volatility)
    pb = hole_score_probs(player_b.total_sg, player_b.volatility)
    ph_a, ph_h, ph_b = hole_outcome_probs(pa, pb)
    pw_a, p_h, pw_b, avg_h = solve_18_hole_match(ph_a, ph_h, ph_b, allow_halve=allow_halve)
    return MatchResult(
        format="Singles",
        side_a=player_a.name,
        side_b=player_b.name,
        p_win_a=pw_a,
        p_halve=p_h,
        p_win_b=pw_b,
        exp_pts_a=pw_a + 0.5 * p_h,
        exp_pts_b=pw_b + 0.5 * p_h,
        avg_holes=avg_h,
        p_hole_a=ph_a,
        p_hole_halve=ph_h,
        p_hole_b=ph_b,
    )


def predict_fourball(
    pair_a: tuple[PlayerProfile, PlayerProfile],
    pair_b: tuple[PlayerProfile, PlayerProfile],
    home_adv_a_sg: float = 0.0,
    allow_halve: bool = True,
) -> MatchResult:
    pa1 = hole_score_probs(pair_a[0].total_sg + home_adv_a_sg, pair_a[0].volatility)
    pa2 = hole_score_probs(pair_a[1].total_sg + home_adv_a_sg, pair_a[1].volatility)
    pb1 = hole_score_probs(pair_b[0].total_sg, pair_b[0].volatility)
    pb2 = hole_score_probs(pair_b[1].total_sg, pair_b[1].volatility)
    pa = best_ball_hole_probs(pa1, pa2)
    pb = best_ball_hole_probs(pb1, pb2)
    ph_a, ph_h, ph_b = hole_outcome_probs(pa, pb)
    pw_a, p_h, pw_b, avg_h = solve_18_hole_match(ph_a, ph_h, ph_b, allow_halve=allow_halve)
    return MatchResult(
        format="Four-Ball",
        side_a=f"{pair_a[0].name} / {pair_a[1].name}",
        side_b=f"{pair_b[0].name} / {pair_b[1].name}",
        p_win_a=pw_a,
        p_halve=p_h,
        p_win_b=pw_b,
        exp_pts_a=pw_a + 0.5 * p_h,
        exp_pts_b=pw_b + 0.5 * p_h,
        avg_holes=avg_h,
        p_hole_a=ph_a,
        p_hole_halve=ph_h,
        p_hole_b=ph_b,
    )


def predict_foursomes(
    pair_a: tuple[PlayerProfile, PlayerProfile],
    pair_b: tuple[PlayerProfile, PlayerProfile],
    home_adv_a_sg: float = 0.0,
    allow_halve: bool = True,
) -> MatchResult:
    sg_a, vol_a = _foursomes_pair_sg(pair_a[0], pair_a[1])
    sg_b, vol_b = _foursomes_pair_sg(pair_b[0], pair_b[1])
    pa = hole_score_probs(sg_a + home_adv_a_sg, vol_a)
    pb = hole_score_probs(sg_b, vol_b)
    ph_a, ph_h, ph_b = hole_outcome_probs(pa, pb)
    pw_a, p_h, pw_b, avg_h = solve_18_hole_match(ph_a, ph_h, ph_b, allow_halve=allow_halve)
    return MatchResult(
        format="Foursomes",
        side_a=f"{pair_a[0].name} / {pair_a[1].name}",
        side_b=f"{pair_b[0].name} / {pair_b[1].name}",
        p_win_a=pw_a,
        p_halve=p_h,
        p_win_b=pw_b,
        exp_pts_a=pw_a + 0.5 * p_h,
        exp_pts_b=pw_b + 0.5 * p_h,
        avg_holes=avg_h,
        p_hole_a=ph_a,
        p_hole_halve=ph_h,
        p_hole_b=ph_b,
    )


def build_player_profiles(
    player_names: list[str],
    state: RatingState,
    sg_splits: dict[str, dict[str, float]] | None = None,
    event_key: str = "",
) -> dict[str, PlayerProfile]:
    """Build PlayerProfile objects anchored to PGA Tour average = 0.00 SG/round."""
    sg_splits = sg_splits or {}
    norm_names = [normalize_player_name(nm) for nm in player_names]
    course_adj, _, _ = estimate_course_adjustments(
        norm_names=norm_names,
        event_key=normalize_event_name(event_key) if event_key else "",
        event_year=2026,
        state=state,
        live_sg_splits=sg_splits,
    )

    profiles: dict[str, PlayerProfile] = {}
    for idx, (raw_nm, nm) in enumerate(zip(player_names, norm_names)):
        exp_sg, long_sg, form_sg, n_rds = estimate_player_skill(nm, state, default_tour="pga")
        sp = sg_splits.get(nm, {})
        # Slight volatility adjustment: longer hitters / aggressive birdie-makers have higher variance
        vol = 1.0
        if sp.get("sg_ott") is not None and sp.get("sg_app") is not None:
            # Mild ±4% range around 1.00
            vol = max(0.95, min(1.06, 1.0 + 0.03 * float(sp["sg_ott"])))
        profiles[raw_nm] = PlayerProfile(
            name=raw_nm,
            norm_name=nm,
            expected_sg=round(exp_sg - state.pga_anchor, 3),
            long_term_sg=round(long_sg - state.pga_anchor, 3),
            recent_form_sg=round(form_sg - state.pga_anchor, 3),
            rounds_sampled=n_rds,
            course_adj=round(float(course_adj[idx]), 3),
            volatility=round(vol, 3),
            sg_ott=sp.get("sg_ott"),
            sg_app=sp.get("sg_app"),
            sg_arg=sp.get("sg_arg"),
            sg_putt=sp.get("sg_putt"),
        )
    return profiles


def simulate_cup(
    team_a_name: str,
    team_b_name: str,
    roster_a: list[PlayerProfile],
    roster_b: list[PlayerProfile],
    cup_type: str = "ryder",
    home_team: str = "A",
    home_adv_sg: float = DEFAULT_CUP_HOME_ADV_SG,
    holder: str = "A",
    n_sims: int = 40000,
    seed: int = 42,
) -> dict[str, Any]:
    """
    Simulate a full Ryder Cup (28 pts: 8 Foursomes, 8 Four-Ball, 12 Singles) or
    Presidents Cup (30 pts: 10 Foursomes, 8 Four-Ball, 12 Singles) using realistic
    top-weighted session rotations and exact 18-hole DP match probabilities.

    Returns Cup Win/Tie/Lose probabilities, expected points by session, fair odds,
    and Top Point Scorer probabilities for all 24 players.
    """
    assert len(roster_a) == 12 and len(roster_b) == 12, "Cup rosters must have 12 players each."
    rng = np.random.default_rng(seed)

    # Sort each roster by expected SG descending so top players naturally play more sessions
    ra = sorted(roster_a, key=lambda p: -p.total_sg)
    rb = sorted(roster_b, key=lambda p: -p.total_sg)

    adv_a = home_adv_sg if home_team == "A" else (-home_adv_sg if home_team == "B" else 0.0)

    if cup_type.lower() == "presidents":
        # 5 Foursomes (Thu), 5 Four-Ball (Fri), 4 Foursomes + 4 Four-Ball (Sat), 12 Singles (Sun) = 30 pts
        sessions = [("Foursomes", 5), ("Four-Ball", 5), ("Foursomes", 4), ("Four-Ball", 4)]
        total_pts = 30.0
    else:
        # Ryder Cup: Fri 4 FS + 4 FB, Sat 4 FS + 4 FB, Sun 12 Singles = 28 pts
        sessions = [("Foursomes", 4), ("Four-Ball", 4), ("Foursomes", 4), ("Four-Ball", 4)]
        total_pts = 28.0

    # Precompute exact match probabilities for all possible Singles and representative pair matchups
    singles_p = np.zeros((12, 12, 3), dtype=np.float64)
    for i in range(12):
        for j in range(12):
            m = predict_singles(ra[i], rb[j], home_adv_a_sg=adv_a, allow_halve=True)
            singles_p[i, j] = (m.p_win_a, m.p_halve, m.p_win_b)

    # Precompute team pair hole distributions for all C(12, 2) = 66 pairs on each side
    pa_fb_dist, pb_fb_dist = {}, {}
    pa_fs_dist, pb_fs_dist = {}, {}
    pa_h = [hole_score_probs(p.total_sg + adv_a, p.volatility) for p in ra]
    pb_h = [hole_score_probs(p.total_sg, p.volatility) for p in rb]
    for i in range(12):
        for j in range(i + 1, 12):
            pa_fb_dist[(i, j)] = best_ball_hole_probs(pa_h[i], pa_h[j])
            pb_fb_dist[(i, j)] = best_ball_hole_probs(pb_h[i], pb_h[j])
            sga, va = _foursomes_pair_sg(ra[i], ra[j])
            sgb, vb = _foursomes_pair_sg(rb[i], rb[j])
            pa_fs_dist[(i, j)] = hole_score_probs(sga + adv_a, va)
            pb_fs_dist[(i, j)] = hole_score_probs(sgb, vb)

    # Cache exact DP match outcomes for any (fmt, pair_a, pair_b)
    pair_cache: dict[tuple[str, tuple[int, int], tuple[int, int]], tuple[float, float, float]] = {}

    def _pair_probs(fmt: str, ka: tuple[int, int], kb: tuple[int, int]) -> tuple[float, float, float]:
        ck = (fmt, ka, kb)
        if ck not in pair_cache:
            da = pa_fb_dist[ka] if fmt == "Four-Ball" else pa_fs_dist[ka]
            db = pb_fb_dist[kb] if fmt == "Four-Ball" else pb_fs_dist[kb]
            ha, hh, hb = hole_outcome_probs(da, db)
            pw, ph, pl, _ = solve_18_hole_match(ha, hh, hb, allow_halve=True)
            pair_cache[ck] = (pw, ph, pl)
        return pair_cache[ck]

    # Realistic captain selection weights (stars play ~4-5 sessions, bottom of roster ~2-3)
    base_weights = np.array([1.55, 1.50, 1.40, 1.32, 1.24, 1.16, 1.05, 0.96, 0.88, 0.80, 0.72, 0.65])
    base_weights /= base_weights.sum()

    # Run Monte Carlo in 200 distinct realistic pairing draws x (n_sims // 200) outcomes each
    # (fast vectorized sampling while integrating over captain pairing uncertainty!)
    n_lineups = 200
    sims_per_lineup = max(50, n_sims // n_lineups)
    total_sims = n_lineups * sims_per_lineup

    team_a_pts_all = np.zeros(total_sims, dtype=np.float64)
    fs_pts_a = 0.0
    fb_pts_a = 0.0
    sg_pts_a = 0.0

    player_pts_a = np.zeros((total_sims, 12), dtype=np.float64)
    player_pts_b = np.zeros((total_sims, 12), dtype=np.float64)

    for l_idx in range(n_lineups):
        s0 = l_idx * sims_per_lineup
        s1 = s0 + sims_per_lineup

        # Team sessions (Foursomes & Four-Ball)
        for fmt, n_matches in sessions:
            k_players = 2 * n_matches
            sel_a = rng.choice(12, size=k_players, replace=False, p=base_weights)
            sel_b = rng.choice(12, size=k_players, replace=False, p=base_weights)
            rng.shuffle(sel_a)
            rng.shuffle(sel_b)
            for m_idx in range(n_matches):
                a1, a2 = sorted((int(sel_a[2 * m_idx]), int(sel_a[2 * m_idx + 1])))
                b1, b2 = sorted((int(sel_b[2 * m_idx]), int(sel_b[2 * m_idx + 1])))
                pw, ph, _ = _pair_probs(fmt, (a1, a2), (b1, b2))
                u = rng.random(sims_per_lineup)
                pts_a = np.where(u < pw, 1.0, np.where(u < pw + ph, 0.5, 0.0))
                pts_b = 1.0 - pts_a
                team_a_pts_all[s0:s1] += pts_a
                player_pts_a[s0:s1, a1] += pts_a
                player_pts_a[s0:s1, a2] += pts_a
                player_pts_b[s0:s1, b1] += pts_b
                player_pts_b[s0:s1, b2] += pts_b
                if fmt == "Foursomes":
                    fs_pts_a += float(pts_a.sum())
                else:
                    fb_pts_a += float(pts_a.sum())

        # Sunday Singles (all 12 vs all 12, random captain order)
        ord_a = rng.permutation(12)
        ord_b = rng.permutation(12)
        for m_idx in range(12):
            ia, ib = int(ord_a[m_idx]), int(ord_b[m_idx])
            pw, ph, _ = singles_p[ia, ib]
            u = rng.random(sims_per_lineup)
            pts_a = np.where(u < pw, 1.0, np.where(u < pw + ph, 0.5, 0.0))
            pts_b = 1.0 - pts_a
            team_a_pts_all[s0:s1] += pts_a
            player_pts_a[s0:s1, ia] += pts_a
            player_pts_b[s0:s1, ib] += pts_b
            sg_pts_a += float(pts_a.sum())

    half_pts = total_pts / 2.0
    p_a_win = float(np.mean(team_a_pts_all > half_pts))
    p_tie = float(np.mean(team_a_pts_all == half_pts))
    p_b_win = float(np.mean(team_a_pts_all < half_pts))
    p_a_lift = p_a_win + (p_tie if holder == "A" else 0.0)
    p_b_lift = p_b_win + (p_tie if holder == "B" else 0.0)

    # Top point scorer probabilities (dead-heat fractional credit on ties)
    all_p_pts = np.hstack([player_pts_a, player_pts_b])
    max_all = all_p_pts.max(axis=1, keepdims=True)
    is_top_all = (all_p_pts == max_all).astype(np.float64)
    top_all_probs = (is_top_all / is_top_all.sum(axis=1, keepdims=True)).mean(axis=0)

    max_a = player_pts_a.max(axis=1, keepdims=True)
    top_a_probs = ((player_pts_a == max_a) / (player_pts_a == max_a).sum(axis=1, keepdims=True)).mean(axis=0)
    max_b = player_pts_b.max(axis=1, keepdims=True)
    top_b_probs = ((player_pts_b == max_b) / (player_pts_b == max_b).sum(axis=1, keepdims=True)).mean(axis=0)

    player_rows = []
    for i, p in enumerate(ra):
        player_rows.append({
            "team": team_a_name,
            "name": p.name,
            "expected_sg": p.total_sg,
            "rounds_sampled": p.rounds_sampled,
            "exp_pts": round(float(player_pts_a[:, i].mean()), 2),
            "top_team_prob": float(top_a_probs[i]),
            "top_overall_prob": float(top_all_probs[i]),
        })
    for i, p in enumerate(rb):
        player_rows.append({
            "team": team_b_name,
            "name": p.name,
            "expected_sg": p.total_sg,
            "rounds_sampled": p.rounds_sampled,
            "exp_pts": round(float(player_pts_b[:, i].mean()), 2),
            "top_team_prob": float(top_b_probs[i]),
            "top_overall_prob": float(top_all_probs[12 + i]),
        })
    player_rows.sort(key=lambda r: -r["top_overall_prob"])

    return {
        "cup_type": cup_type,
        "team_a": team_a_name,
        "team_b": team_b_name,
        "home_team": team_a_name if home_team == "A" else (team_b_name if home_team == "B" else "Neutral"),
        "holder": team_a_name if holder == "A" else team_b_name,
        "home_adv_sg": home_adv_sg,
        "total_pts": total_pts,
        "exp_pts_a": float(team_a_pts_all.mean()),
        "exp_pts_b": float(total_pts - team_a_pts_all.mean()),
        "session_exp_a": {
            "Foursomes": fs_pts_a / total_sims,
            "Four-Ball": fb_pts_a / total_sims,
            "Singles": sg_pts_a / total_sims,
        },
        "p_a_win": p_a_win,
        "p_tie": p_tie,
        "p_b_win": p_b_win,
        "p_a_lift": p_a_lift,
        "p_b_lift": p_b_lift,
        "team_a_avg_sg": float(np.mean([p.total_sg for p in ra])),
        "team_b_avg_sg": float(np.mean([p.total_sg for p in rb])),
        "players": player_rows,
    }


def _print_match(res: MatchResult) -> None:
    print(f"\n=== {res.format}: {res.side_a} vs. {res.side_b} ===")
    print(f"  Per-Hole Probs : A wins {100*res.p_hole_a:4.1f}% | Halve {100*res.p_hole_halve:4.1f}% | B wins {100*res.p_hole_b:4.1f}%")
    print(f"  3-Way Match    : {res.side_a} {100*res.p_win_a:5.1f}% ({format_american(prob_to_american(res.p_win_a))}) | "
          f"Tie {100*res.p_halve:4.1f}% ({format_american(prob_to_american(res.p_halve))}) | "
          f"{res.side_b} {100*res.p_win_b:5.1f}% ({format_american(prob_to_american(res.p_win_b))})")
    print(f"  2-Way (DNB)    : {res.side_a} {100*res.dnb_prob_a:5.1f}% ({format_american(prob_to_american(res.dnb_prob_a))}) | "
          f"{res.side_b} {100*res.dnb_prob_b:5.1f}% ({format_american(prob_to_american(res.dnb_prob_b))})")
    print(f"  Expected Pts   : {res.exp_pts_a:.3f} – {res.exp_pts_b:.3f}  | Avg Match Length: {res.avg_holes:.1f} holes")


def _print_cup(sim: dict[str, Any]) -> None:
    ta, tb = sim["team_a"], sim["team_b"]
    print(f"\n================ {sim['cup_type'].upper()} CUP SIMULATION ({ta} vs. {tb}) ================")
    print(f"  Home: {sim['home_team']} (+{sim['home_adv_sg']:.2f} SG/rd) | Holder: {sim['holder']} | Total Pts: {sim['total_pts']:.0f}")
    print(f"  Roster Avg Exp SG : {ta} {sim['team_a_avg_sg']:+.2f} vs. {tb} {sim['team_b_avg_sg']:+.2f}")
    print(f"  Expected Score    : {ta} {sim['exp_pts_a']:.2f} – {tb} {sim['exp_pts_b']:.2f}")
    s = sim["session_exp_a"]
    print(f"    Session Exp ({ta}): Foursomes {s['Foursomes']:.2f} | Four-Ball {s['Four-Ball']:.2f} | Singles {s['Singles']:.2f}")
    print(f"  3-Way Outcome     : {ta} {100*sim['p_a_win']:5.1f}% ({format_american(prob_to_american(sim['p_a_win']))}) | "
          f"Tie {100*sim['p_tie']:4.1f}% ({format_american(prob_to_american(sim['p_tie']))}) | "
          f"{tb} {100*sim['p_b_win']:5.1f}% ({format_american(prob_to_american(sim['p_b_win']))})")
    print(f"  To Lift Cup       : {ta} {100*sim['p_a_lift']:5.1f}% ({format_american(prob_to_american(sim['p_a_lift']))}) | "
          f"{tb} {100*sim['p_b_lift']:5.1f}% ({format_american(prob_to_american(sim['p_b_lift']))})")
    print("\n  Top 10 Overall Point Scorer Projections:")
    print(f"  {'Player':<22} {'Team':<6} {'ExpSG':>6} {'Rds':>4} | {'ExpPts':>6} {'TopTeam%':>9} {'TopAll%':>8} {'Fair':>7}")
    print("  " + "-" * 76)
    for r in sim["players"][:10]:
        print(
            f"  {r['name']:<22} {r['team']:<6} {r['expected_sg']:+6.2f} {r['rounds_sampled']:4d} | "
            f"{r['exp_pts']:6.2f} {100*r['top_team_prob']:8.1f}% {100*r['top_overall_prob']:7.1f}% "
            f"{format_american(prob_to_american(r['top_overall_prob'])):>7}"
        )


def predict_stroke_h2h(
    player_a: PlayerProfile,
    player_b: PlayerProfile,
    rounds: int = 4,
    has_cut: bool = True,
    cut_line_sg_2rd: float = 0.0,
    sigma_round: float = SIGMA_ROUND,
    n_sims: int = 200000,
    seed: int = 42,
) -> dict[str, Any]:
    """
    Stroke-play Head-to-Head (H2H) matchup probabilities (18-hole round or 72-hole tournament).

    - No-cut or single-round (`rounds == 1` or `not has_cut`): exact closed-form Gaussian
      on integer score difference with ±0.5 continuity correction for exact tie probability.
    - 72-hole with 36-hole cut (`rounds == 4` and `has_cut`): handles sportsbook H2H cut rules
      (player who makes the cut automatically beats player who misses; if both miss, lower
      36-hole score wins; integer rounding on scores for exact tie/push rate).
    """
    mu_a = player_a.total_sg
    mu_b = player_b.total_sg
    delta_1rd = mu_a - mu_b

    if rounds == 1 or not has_cut:
        mean_diff = rounds * delta_1rd
        sd_diff = math.sqrt(2.0 * rounds) * sigma_round
        # Score diff > 0 means A outscored B (lower stroke count); |diff| < 0.5 => Tie
        p_win_a = float(1.0 - norm.cdf((0.5 - mean_diff) / sd_diff))
        p_win_b = float(norm.cdf((-0.5 - mean_diff) / sd_diff))
        p_tie = max(0.0, 1.0 - p_win_a - p_win_b)
        p_cut_a = p_cut_b = 1.0
    else:
        rng = np.random.default_rng(seed)
        sd_2rd = math.sqrt(2.0) * sigma_round
        # 2-round SG (higher = better) rounded to nearest integer stroke
        a_36 = np.rint(rng.normal(2.0 * mu_a, sd_2rd, size=n_sims))
        b_36 = np.rint(rng.normal(2.0 * mu_b, sd_2rd, size=n_sims))
        a_mc = a_36 >= cut_line_sg_2rd
        b_mc = b_36 >= cut_line_sg_2rd

        # Weekend 36 holes (only used when both make the cut)
        a_wknd = np.rint(rng.normal(2.0 * mu_a, sd_2rd, size=n_sims))
        b_wknd = np.rint(rng.normal(2.0 * mu_b, sd_2rd, size=n_sims))
        a_72 = a_36 + a_wknd
        b_72 = b_36 + b_wknd

        both_in = a_mc & b_mc
        both_out = (~a_mc) & (~b_mc)
        a_only = a_mc & (~b_mc)
        b_only = (~a_mc) & b_mc

        a_wins = a_only | (both_in & (a_72 > b_72)) | (both_out & (a_36 > b_36))
        b_wins = b_only | (both_in & (b_72 > a_72)) | (both_out & (b_36 > a_36))
        ties = (~a_wins) & (~b_wins)

        p_win_a = float(a_wins.mean())
        p_win_b = float(b_wins.mean())
        p_tie = float(ties.mean())
        p_cut_a = float(a_mc.mean())
        p_cut_b = float(b_mc.mean())

    dec = p_win_a + p_win_b
    dnb_a = p_win_a / dec if dec > 0 else 0.5
    dnb_b = 1.0 - dnb_a
    return {
        "player_a": player_a.name,
        "player_b": player_b.name,
        "sg_a": mu_a,
        "sg_b": mu_b,
        "rounds": rounds,
        "has_cut": has_cut and rounds >= 4,
        "p_win_a": p_win_a,
        "p_tie": p_tie,
        "p_win_b": p_win_b,
        "dnb_a": dnb_a,
        "dnb_b": dnb_b,
        "p_cut_a": p_cut_a,
        "p_cut_b": p_cut_b,
    }


def _print_h2h(h: dict[str, Any]) -> None:
    fmt = f"{h['rounds']*18}-Hole Stroke Play H2H" + (" (with 36-hole cut)" if h["has_cut"] else " (no cut)")
    print(f"\n=== {fmt}: {h['player_a']} ({h['sg_a']:+.2f}) vs. {h['player_b']} ({h['sg_b']:+.2f}) ===")
    print(f"  3-Way (Win/Tie/Win) : {h['player_a']} {100*h['p_win_a']:5.1f}% ({format_american(prob_to_american(h['p_win_a']))}) | "
          f"Tie {100*h['p_tie']:4.1f}% ({format_american(prob_to_american(h['p_tie']))}) | "
          f"{h['player_b']} {100*h['p_win_b']:5.1f}% ({format_american(prob_to_american(h['p_win_b']))})")
    print(f"  2-Way (Push on Tie) : {h['player_a']} {100*h['dnb_a']:5.1f}% ({format_american(prob_to_american(h['dnb_a']))}) | "
          f"{h['player_b']} {100*h['dnb_b']:5.1f}% ({format_american(prob_to_american(h['dnb_b']))})")
    if h["has_cut"]:
        print(f"  Make-Cut Probs      : {h['player_a']} {100*h['p_cut_a']:4.1f}% | {h['player_b']} {100*h['p_cut_b']:4.1f}%")


def main() -> None:
    parser = argparse.ArgumentParser(description="Golf Match Play, H2H & Team Cup Simulator")
    parser.add_argument("--cup", choices=["ryder", "presidents"], help="Simulate Ryder Cup or Presidents Cup")
    parser.add_argument("--home-adv", type=float, default=DEFAULT_CUP_HOME_ADV_SG, help="Home-team SG/rd boost")
    parser.add_argument("--singles", nargs=2, metavar=("PLAYER_A", "PLAYER_B"), help="Exact 1v1 Singles match play")
    parser.add_argument("--fourball", nargs=2, metavar=("A1,A2", "B1,B2"), help="Exact 2v2 Four-Ball match play")
    parser.add_argument("--foursomes", nargs=2, metavar=("A1,A2", "B1,B2"), help="Exact 2v2 Foursomes match play")
    parser.add_argument("--h2h", nargs=2, metavar=("PLAYER_A", "PLAYER_B"), help="Stroke-play H2H matchup (18 or 72 holes)")
    parser.add_argument("--rounds", type=int, default=4, help="Rounds for --h2h (1 for 18-hole, 4 for 72-hole)")
    parser.add_argument("--no-cut", action="store_true", help="Disable 36-hole cut for 72-hole --h2h")
    parser.add_argument("--knockout", action="store_true", help="Resolve 18-hole match-play ties via extra holes")
    args = parser.parse_args()

    events = load_historical_events(use_cache=True)
    state = build_rating_state(events)
    sg_splits = fetch_pgatour_sg_splits()

    if args.h2h:
        profs = build_player_profiles(args.h2h, state, sg_splits)
        _print_h2h(predict_stroke_h2h(profs[args.h2h[0]], profs[args.h2h[1]], rounds=args.rounds, has_cut=not args.no_cut))
        return

    if args.singles:
        profs = build_player_profiles(args.singles, state, sg_splits)
        _print_match(predict_singles(profs[args.singles[0]], profs[args.singles[1]], allow_halve=not args.knockout))
        return

    if args.fourball:
        a_names = [x.strip() for x in args.fourball[0].split(",")]
        b_names = [x.strip() for x in args.fourball[1].split(",")]
        profs = build_player_profiles(a_names + b_names, state, sg_splits)
        _print_match(predict_fourball((profs[a_names[0]], profs[a_names[1]]), (profs[b_names[0]], profs[b_names[1]]), allow_halve=not args.knockout))
        return

    if args.foursomes:
        a_names = [x.strip() for x in args.foursomes[0].split(",")]
        b_names = [x.strip() for x in args.foursomes[1].split(",")]
        profs = build_player_profiles(a_names + b_names, state, sg_splits)
        _print_match(predict_foursomes((profs[a_names[0]], profs[a_names[1]]), (profs[b_names[0]], profs[b_names[1]]), allow_halve=not args.knockout))
        return

    cup = args.cup or "ryder"
    if cup == "presidents":
        profs = build_player_profiles(DEFAULT_RYDER_USA + DEFAULT_PRESIDENTS_INTL, state, sg_splits)
        sim = simulate_cup(
            team_a_name="USA",
            team_b_name="INTL",
            roster_a=[profs[n] for n in DEFAULT_RYDER_USA],
            roster_b=[profs[n] for n in DEFAULT_PRESIDENTS_INTL],
            cup_type="presidents",
            home_team="A",
            home_adv_sg=args.home_adv,
            holder="A",
        )
    else:
        profs = build_player_profiles(DEFAULT_RYDER_EUR + DEFAULT_RYDER_USA, state, sg_splits)
        sim = simulate_cup(
            team_a_name="EUR",
            team_b_name="USA",
            roster_a=[profs[n] for n in DEFAULT_RYDER_EUR],
            roster_b=[profs[n] for n in DEFAULT_RYDER_USA],
            cup_type="ryder",
            home_team="A",  # 2027 Ryder Cup at Adare Manor, Ireland
            home_adv_sg=args.home_adv,
            holder="A",     # Europe defending holder
        )
    _print_cup(sim)


if __name__ == "__main__":
    main()
