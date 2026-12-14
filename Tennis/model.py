"""
ATP & WTA Quantitative Tennis Model (v3+ Production Engine)
-----------------------------------------------------------
Combines:
  1. Bridge Elo (Main Tour + Challenger/Qualifying) + Game-Share (MOV) Elo + Glicko RD
  2. Dual-Half-Life (Fast + Slow) Opponent- & Court-Speed-Adjusted Serve/Return Skill
  3. Exact Barnett-Clarke Hierarchical Markov Chain (Best-of-3 & Best-of-5)
  4. Tour-Specific Validated Signals:
       - ATP: Indoor vs. Outdoor Elo, Tier-Step-Up (Main Tour Share), SPW Volatility, Extreme Yips Flag
       - WTA: Surface-Transition Penalty, Fast DF/2nd-Serve & Drift, Extreme Yips Flag, SPW Volatility
  5. EM-BMA Ensemble (LogisticRegression + HistGradientBoosting + Regularized MLP)
"""

from __future__ import annotations

import math
import re
from collections import defaultdict, deque
from typing import Any

import numpy as np
import pandas as pd
from scipy.optimize import minimize
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, brier_score_loss, log_loss, roc_auc_score
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from data_sources import infer_indoor, normalize_name
from markov import FastMarkov, logit
from odds import prob_to_american

SET_RE = re.compile(r"(\d+)-(\d+)")

CORE_FEATURES = [
    "elo_all_diff", "elo_surf_diff", "gelo_all_diff", "gelo_surf_diff",
    "elo_bo5_inter", "gelo_bo5_inter", "rd_diff", "elo_mom_diff",
    "markov_slow_logit", "markov_fast_logit", "dom_ratio_diff",
    "spw_slow_diff", "rpw_slow_diff", "spw_fast_diff", "rpw_fast_diff", "ace_diff",
    "log_rank_diff", "log_pts_diff",
    "m3_diff", "m7_diff", "m14_diff", "c7_diff", "w10_diff",
    "log_off_diff", "rust45_diff", "h2h_diff", "age_diff", "peak_age_diff", "ht_diff", "lefty_diff",
]

ATP_FEATURES = CORE_FEATURES + [
    "elo_env_diff", "indoor_x_spw", "main10_diff", "spw_vol_diff", "yips_tail_diff",
]

WTA_FEATURES = CORE_FEATURES + [
    "surf_trans_diff", "df2_fast_diff", "df2_drift_diff", "yips_tail_diff", "spw_vol_diff", "age_x_rd_diff",
]

LEVEL_K_MULT = {
    "G": 1.15, "M": 1.05, "F": 1.05, "A": 1.0,
    "P": 1.05, "PM": 1.05, "I": 1.0, "D": 0.85, "C": 0.72,
}


def parse_game_share(score_str: str) -> tuple[int, int, int, int]:
    """Return (games_w, games_l, sets_w, sets_l) from a tennis score string."""
    if not isinstance(score_str, str) or not score_str:
        return 0, 0, 0, 0
    gw = gl = sw = sl = 0
    for token in score_str.replace(",", " ").split():
        tok = token.split("(")[0]
        m = SET_RE.fullmatch(tok)
        if not m:
            continue
        a, b = int(m.group(1)), int(m.group(2))
        if a >= 9 or b >= 9:
            if a > b:
                gw += 1; sw += 1
            else:
                gl += 1; sl += 1
        else:
            gw += a; gl += b
            if a > b:
                sw += 1
            elif b > a:
                sl += 1
    return gw, gl, sw, sl


def compute_ece(y_true: np.ndarray, y_prob: np.ndarray, n_bins: int = 10) -> float:
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    for i in range(n_bins):
        mask = (y_prob >= bins[i]) & (y_prob < bins[i + 1])
        if mask.sum() > 0:
            ece += (mask.sum() / len(y_true)) * abs(y_true[mask].mean() - y_prob[mask].mean())
    return float(ece)


def fit_em_weights(preds_list: list[np.ndarray], y_val: np.ndarray) -> np.ndarray:
    """Optimize simplex ensemble weights on validation log-loss."""
    k = len(preds_list)
    P = np.column_stack(preds_list)

    def loss_fn(w):
        w = np.maximum(w, 0.0)
        s = w.sum()
        w = w / s if s > 0 else np.ones(k) / k
        p = np.clip(P @ w, 1e-6, 1.0 - 1e-6)
        return log_loss(y_val, p)

    res = minimize(loss_fn, np.ones(k) / k, bounds=[(0.0, 1.0)] * k)
    w = np.maximum(res.x, 0.0)
    return w / w.sum() if w.sum() > 0 else np.ones(k) / k


class TourStateEngine:
    """
    Strictly chronological online rating, serve/return, yips, and situational state tracker.
    Keyed by normalized player names for seamless cross-source inference.
    """

    def __init__(self, tour: str):
        self.tour = tour.lower()
        self.surf_mu_spw = (
            {"Hard": 0.642, "Clay": 0.618, "Grass": 0.668}
            if self.tour == "atp"
            else {"Hard": 0.565, "Clay": 0.548, "Grass": 0.585}
        )
        self.default_ace = 0.08 if self.tour == "atp" else 0.04
        self.default_df2 = 0.11 if self.tour == "atp" else 0.14
        self.default_ht = 185.0 if self.tour == "atp" else 174.0

        # Ratings
        self.elo_all: dict[str, float] = {}
        self.elo_surf: dict[str, dict[str, float]] = {}
        self.elo_env: dict[str, dict[str, float]] = {}
        self.gelo_all: dict[str, float] = {}
        self.gelo_surf: dict[str, dict[str, float]] = {}
        self.rd_all: dict[str, float] = {}
        self.rd_surf: dict[str, dict[str, float]] = {}
        self.elo_hist: dict[str, list[tuple[pd.Timestamp, float]]] = {}

        # Dual-half-life opponent- & court-speed-adjusted serve/return
        self.spw_slow: dict[str, float] = {}
        self.rpw_slow: dict[str, float] = {}
        self.spw_fast: dict[str, float] = {}
        self.rpw_fast: dict[str, float] = {}
        self.spw_surf: dict[str, dict[str, float]] = {}
        self.rpw_surf: dict[str, dict[str, float]] = {}
        self.stat_n: dict[str, int] = {}
        self.stat_ns: dict[str, dict[str, int]] = {}
        self.ace_r: dict[str, float] = {}

        # Serve slump / yips & volatility
        self.df2_fast: dict[str, float] = {}
        self.df2_slow: dict[str, float] = {}
        self.spw_hist: dict[str, list[float]] = {}

        # Tournament court-speed index
        self.t_speed_sum: dict[str, float] = {}
        self.t_speed_n: dict[str, int] = {}

        # Situational & bio
        self.last_date: dict[str, pd.Timestamp] = {}
        self.last_surf: dict[str, str] = {}
        self.last_surf_date: dict[str, dict[str, pd.Timestamp]] = {}
        self.recent_matches: dict[str, list[tuple[pd.Timestamp, float, float, float]]] = {}
        self.h2h: dict[tuple[str, str], int] = {}
        self.player_rank: dict[str, float] = {}
        self.player_pts: dict[str, float] = {}
        self.player_rank_date: dict[str, pd.Timestamp] = {}
        self.player_age: dict[str, tuple[float, pd.Timestamp]] = {}
        self.player_ht: dict[str, float] = {}
        self.player_hand: dict[str, str] = {}
        self.display_name: dict[str, str] = {}
        self.last_match_date: pd.Timestamp | None = None

    def _elo_momentum(self, p: str, dt: pd.Timestamp) -> float:
        """Return 180-day Elo change (positive = fast-rising player, negative = declining)."""
        cur = self.elo_all.get(p)
        hist = getattr(self, "elo_hist", {}).get(p)
        if cur is None or not hist:
            return 0.0
        target = dt - pd.Timedelta(days=180)
        ref = hist[0][1]
        for d0, e0 in hist:
            if d0 <= target:
                ref = e0
            else:
                break
        return cur - ref

    def _init_player(self, p: str, surf: str, env: str, is_main: bool, rank_val: Any = None) -> None:
        if p not in self.elo_all:
            if pd.notna(rank_val) and float(rank_val) > 0:
                base = min(max(1650.0 - 85.0 * math.log(max(float(rank_val), 1.0)), 950.0), 1750.0)
            else:
                base = 1480.0 if is_main else 1360.0
            self.elo_all[p] = base
            self.gelo_all[p] = base
            self.rd_all[p] = 180.0
            self.elo_surf[p] = {}
            self.elo_env[p] = {}
            self.gelo_surf[p] = {}
            self.rd_surf[p] = {}
            self.spw_surf[p] = {}
            self.rpw_surf[p] = {}
            self.stat_ns[p] = {}
            self.last_surf_date[p] = {}
            self.recent_matches[p] = []
            self.spw_hist[p] = []
            self.elo_hist[p] = []

        if surf not in self.elo_surf[p]:
            self.elo_surf[p][surf] = self.elo_all[p]
            self.gelo_surf[p][surf] = self.gelo_all[p]
            self.rd_surf[p][surf] = 180.0
        if env not in self.elo_env[p]:
            self.elo_env[p][env] = self.elo_surf[p][surf]

    def resolve_player_key(self, raw_name: str) -> tuple[str, bool]:
        """Match an external player name (e.g. ESPN) to our historical state table."""
        k = normalize_name(raw_name)
        if k in self.elo_all:
            return k, True
        parts = k.split()
        # Handle reversed family/given name order (e.g., "Zhang Shuai" <-> "Shuai Zhang")
        if len(parts) == 2:
            rev = f"{parts[1]} {parts[0]}"
            if rev in self.elo_all:
                return rev, True
        # Try last-name + first-initial match if exact normalized name misses
        if len(parts) >= 2:
            last = parts[-1]
            first_init = parts[0][0]
            candidates = [
                pk for pk in self.elo_all
                if pk.endswith(" " + last) and pk.startswith(first_init)
            ]
            if len(candidates) == 1:
                return candidates[0], True
            if len(candidates) > 1:
                candidates.sort(key=lambda c: self.last_date.get(c, pd.Timestamp("2000-01-01")), reverse=True)
                return candidates[0], True
        return k, False

    def _effective_rd(self, p: str, surf: str, dt: pd.Timestamp) -> tuple[float, float]:
        rd_a = self.rd_all.get(p, 180.0)
        rd_s = self.rd_surf.get(p, {}).get(surf, 180.0)
        ld = self.last_date.get(p)
        if ld is not None:
            days = max((dt - ld).days, 0)
            if days > 14:
                rd_a = min(220.0, math.sqrt(rd_a ** 2 + 1.2 * days))
                rd_s = min(220.0, math.sqrt(rd_s ** 2 + 1.5 * days))
        return rd_a, rd_s

    def extract_match_features(
        self,
        pa: str,
        pb: str,
        surface: str,
        tourney_name: str,
        best_of: int,
        dt: pd.Timestamp,
        markov: FastMarkov,
        indoor: int = 0,
        rank_a: Any = None,
        rank_b: Any = None,
        pts_a: Any = None,
        pts_b: Any = None,
        age_a: Any = None,
        age_b: Any = None,
    ) -> tuple[dict[str, float], dict[str, Any]]:
        """Compute full feature vector + interpretable diagnostics for matchup (pa vs pb)."""
        surf = surface if surface in ("Hard", "Clay", "Grass") else "Hard"
        env = f"{surf}_{'I' if indoor else 'O'}" if surf == "Hard" else surf
        tkey = f"{(tourney_name or '').lower().strip()}_{surf.lower()}"
        mu_surf = self.surf_mu_spw[surf] + (0.012 if (surf == "Hard" and indoor) else 0.0)
        tn = self.t_speed_n.get(tkey, 0)
        t_bias = self.t_speed_sum.get(tkey, 0.0) / (tn + 60.0) if tn > 0 else 0.0
        mu = mu_surf + t_bias

        # Staleness guard: if upstream match CSV lags >14d behind match date,
        # avoid injecting fake "rust", RD inflation, or surface-transition penalties.
        data_lag = (dt - self.last_match_date).days if self.last_match_date is not None else 0
        is_stale = data_lag > 14
        ref_dt = self.last_match_date if (is_stale and self.last_match_date is not None) else dt

        ea_all = self.elo_all.get(pa, 1480.0)
        eb_all = self.elo_all.get(pb, 1480.0)
        ea_s = self.elo_surf.get(pa, {}).get(surf, ea_all)
        eb_s = self.elo_surf.get(pb, {}).get(surf, eb_all)
        ea_env = self.elo_env.get(pa, {}).get(env, ea_s)
        eb_env = self.elo_env.get(pb, {}).get(env, eb_s)
        ga_all = self.gelo_all.get(pa, ea_all)
        gb_all = self.gelo_all.get(pb, eb_all)
        ga_s = self.gelo_surf.get(pa, {}).get(surf, ga_all)
        gb_s = self.gelo_surf.get(pb, {}).get(surf, gb_all)
        rd_a, _ = self._effective_rd(pa, surf, ref_dt)
        rd_b, _ = self._effective_rd(pb, surf, ref_dt)

        def get_sr(p: str):
            na = self.stat_n.get(p, 0)
            ns = self.stat_ns.get(p, {}).get(surf, 0)
            sa = na / (na + 8.0)
            ss = ns / (ns + 12.0)
            sp_s = 0.55 * (sa * self.spw_slow.get(p, 0.0)) + 0.45 * (ss * self.spw_surf.get(p, {}).get(surf, 0.0))
            rp_s = 0.55 * (sa * self.rpw_slow.get(p, 0.0)) + 0.45 * (ss * self.rpw_surf.get(p, {}).get(surf, 0.0))
            return sp_s, rp_s, sa * self.spw_fast.get(p, 0.0), sa * self.rpw_fast.get(p, 0.0)

        sp_sa, rp_sa, sp_fa, rp_fa = get_sr(pa)
        sp_sb, rp_sb, sp_fb, rp_fb = get_sr(pb)

        pt_a = min(max(mu + sp_sa - rp_sb, 0.35), 0.85)
        pt_b = min(max(mu + sp_sb - rp_sa, 0.35), 0.85)
        p_mk_slow = markov.prob_match(pt_a, pt_b, best_of)
        p_mk_fast = markov.prob_match(mu + sp_fa - rp_fb, mu + sp_fb - rp_fa, best_of)

        dom_a = math.log(max(0.15, (1.0 - mu_surf) + rp_sa) / max(0.15, (1.0 - mu_surf) - sp_sa))
        dom_b = math.log(max(0.15, (1.0 - mu_surf) + rp_sb) / max(0.15, (1.0 - mu_surf) - sp_sb))

        def get_sit(p: str):
            ld = self.last_date.get(p)
            if is_stale:
                off = 7
            else:
                off = max((dt - ld).days, 0) if ld is not None else 60
            m3 = m7 = m14 = c7 = 0.0
            rec = self.recent_matches.get(p, [])
            if not is_stale:
                for d, mins, won, mflag in rec:
                    dd = (dt - d).days
                    if 0 <= dd <= 3:
                        m3 += mins
                    if 0 <= dd <= 7:
                        m7 += mins
                        c7 += 1
                    if 0 <= dd <= 14:
                        m14 += mins
            last10 = rec[-10:]
            w10 = (sum(x[2] for x in last10) + 2.5) / (len(last10) + 5.0)
            main10 = (sum(x[3] for x in last10) + 1.5) / (len(last10) + 3.0)
            lsd = self.last_surf_date.get(p, {}).get(surf)
            surf_gap = (ref_dt - lsd).days if lsd is not None else 60
            surf_trans = 0.0 if is_stale else (
                1.0 if (self.last_surf.get(p) is not None and self.last_surf.get(p) != surf and surf_gap >= 25) else 0.0
            )
            hist = self.spw_hist.get(p, [])
            vol = float(np.std(hist)) if len(hist) >= 4 else 0.06
            df2_f = self.df2_fast.get(p, self.default_df2)
            df2_s = self.df2_slow.get(p, self.default_df2)
            yips = 1.0 if df2_f > 0.22 else 0.0
            return off, m3, m7, m14, c7, w10, main10, surf_trans, vol, df2_f, df2_s, yips

        off_a, m3_a, m7_a, m14_a, c7_a, w10_a, main10_a, strans_a, vol_a, df2f_a, df2s_a, yips_a = get_sit(pa)
        off_b, m3_b, m7_b, m14_b, c7_b, w10_b, main10_b, strans_b, vol_b, df2f_b, df2s_b, yips_b = get_sit(pb)

        # Rank & points: use fresh rank if available (<120d old), otherwise impute smoothly from current Elo
        # (prevents fake 10x ranking-point gaps when ESPN backfill has no rankings)
        def get_rank_pts(p: str, elo_val: float, raw_r: Any, raw_p: Any) -> tuple[float, float, int | None]:
            if pd.notna(raw_r) and float(raw_r) > 0:
                rv = float(raw_r)
                pv = float(raw_p) if (pd.notna(raw_p) and float(raw_p) > 0) else max(30.0, 11000.0 * (rv ** -0.78))
                return rv, pv, int(round(rv))
            stored_r = self.player_rank.get(p)
            stored_dt = self.player_rank_date.get(p)
            rank_fresh = (stored_r is not None) and (stored_dt is None or (dt - stored_dt).days <= 120)
            if rank_fresh:
                rv = float(stored_r)
                pv = float(self.player_pts.get(p, max(30.0, 11000.0 * (rv ** -0.78))))
                return rv, pv, int(round(rv))
            # Elo-imputed rank/points (smooth inverse of 1650 - 85 * log(rank))
            imp_r = min(max(math.exp((1650.0 - elo_val) / 85.0), 1.0), 500.0)
            imp_p = min(max(11000.0 * (imp_r ** -0.78), 30.0), 12000.0)
            return imp_r, imp_p, None

        ra, pa_pts, disp_rank_a = get_rank_pts(pa, ea_all, rank_a, pts_a)
        rb, pb_pts, disp_rank_b = get_rank_pts(pb, eb_all, rank_b, pts_b)

        def get_age(p: str, raw_age: Any) -> float:
            if pd.notna(raw_age):
                return float(raw_age)
            if p in self.player_age:
                a0, d0 = self.player_age[p]
                return a0 + max((dt - d0).days, 0) / 365.25
            return 25.0

        ag_a = get_age(pa, age_a)
        ag_b = get_age(pb, age_b)
        ht_a = self.player_ht.get(pa, self.default_ht)
        ht_b = self.player_ht.get(pb, self.default_ht)
        left_a = 1.0 if self.player_hand.get(pa) == "L" else 0.0
        left_b = 1.0 if self.player_hand.get(pb) == "L" else 0.0
        h2h_a = self.h2h.get((pa, pb), 0)
        h2h_b = self.h2h.get((pb, pa), 0)

        is_bo5 = 1.0 if best_of == 5 else 0.0
        elo_blend_diff = 0.5 * (ea_all - eb_all) + 0.5 * (ea_s - eb_s)
        gelo_blend_diff = 0.5 * (ga_all - gb_all) + 0.5 * (ga_s - gb_s)

        feats = {
            "elo_all_diff": ea_all - eb_all,
            "elo_surf_diff": ea_s - eb_s,
            "gelo_all_diff": ga_all - gb_all,
            "gelo_surf_diff": ga_s - gb_s,
            "elo_bo5_inter": elo_blend_diff * is_bo5,
            "gelo_bo5_inter": gelo_blend_diff * is_bo5,
            "rd_diff": rd_a - rd_b,
            "elo_mom_diff": self._elo_momentum(pa, dt) - self._elo_momentum(pb, dt),
            "age_x_rd_diff": ((ag_a - 25.0) * (rd_a / 100.0)) - ((ag_b - 25.0) * (rd_b / 100.0)),
            "markov_slow_logit": logit(p_mk_slow),
            "markov_fast_logit": logit(p_mk_fast),
            "dom_ratio_diff": dom_a - dom_b,
            "spw_slow_diff": sp_sa - sp_sb,
            "rpw_slow_diff": rp_sa - rp_sb,
            "spw_fast_diff": sp_fa - sp_fb,
            "rpw_fast_diff": rp_fa - rp_fb,
            "ace_diff": self.ace_r.get(pa, self.default_ace) - self.ace_r.get(pb, self.default_ace),
            "log_rank_diff": math.log(max(rb, 1.0) / max(ra, 1.0)),
            "log_pts_diff": math.log(max(pa_pts, 1.0) / max(pb_pts, 1.0)),
            "m3_diff": m3_a - m3_b,
            "m7_diff": m7_a - m7_b,
            "m14_diff": m14_a - m14_b,
            "c7_diff": c7_a - c7_b,
            "w10_diff": w10_a - w10_b,
            "log_off_diff": math.log1p(min(off_a, 180)) - math.log1p(min(off_b, 180)),
            "rust45_diff": (1.0 if off_a >= 45 else 0.0) - (1.0 if off_b >= 45 else 0.0),
            "h2h_diff": (h2h_a - h2h_b) / (h2h_a + h2h_b + 5.0),
            "age_diff": ag_a - ag_b,
            "peak_age_diff": (ag_a - 25.5) ** 2 - (ag_b - 25.5) ** 2,
            "ht_diff": ht_a - ht_b,
            "lefty_diff": left_a - left_b,
            # Tour-specific validated features
            "elo_env_diff": ea_env - eb_env,
            "indoor_x_spw": float(indoor) * (sp_sa - sp_sb),
            "main10_diff": main10_a - main10_b,
            "surf_trans_diff": strans_a - strans_b,
            "spw_vol_diff": vol_a - vol_b,
            "df2_fast_diff": df2f_a - df2f_b,
            "df2_drift_diff": (df2f_a - df2s_a) - (df2f_b - df2s_b),
            "yips_tail_diff": yips_a - yips_b,
        }

        flags_a, flags_b = [], []
        if yips_a > 0.5:
            flags_a.append(f"Serve Yips ({df2f_a*100:.0f}% DF/2nd)")
        if yips_b > 0.5:
            flags_b.append(f"Serve Yips ({df2f_b*100:.0f}% DF/2nd)")
        if off_a >= 45:
            flags_a.append(f"Rust ({off_a}d off)")
        if off_b >= 45:
            flags_b.append(f"Rust ({off_b}d off)")
        if strans_a > 0.5:
            flags_a.append("Surface Transition")
        if strans_b > 0.5:
            flags_b.append("Surface Transition")

        diag = {
            "elo_a": round(ea_all, 1),
            "elo_b": round(eb_all, 1),
            "surf_elo_a": round(ea_s, 1),
            "surf_elo_b": round(eb_s, 1),
            "rd_a": round(rd_a, 1),
            "rd_b": round(rd_b, 1),
            "rank_a": disp_rank_a,
            "rank_b": disp_rank_b,
            "markov_prob_a": round(p_mk_slow, 4),
            "spw_proj_a": round(pt_a * 100.0, 1),
            "spw_proj_b": round(pt_b * 100.0, 1),
            "straight_sets_a": round(markov.straight_sets_prob(pt_a, pt_b, best_of), 4),
            "straight_sets_b": round(markov.straight_sets_prob(pt_b, pt_a, best_of), 4),
            "h2h": f"{h2h_a}-{h2h_b}",
            "flags_a": flags_a,
            "flags_b": flags_b,
        }
        return feats, diag

    def apply_live_rankings(self, rankings_map: dict[str, tuple[float, float]], as_of_date: Any) -> int:
        """Overlay live ESPN Top-150 rankings & points onto player state."""
        dt = pd.Timestamp(as_of_date)
        updated = 0
        for raw_k, (rk, pts) in rankings_map.items():
            k, _ = self.resolve_player_key(raw_k)
            self.player_rank[k] = rk
            self.player_pts[k] = pts
            self.player_rank_date[k] = dt
            updated += 1
        return updated

    def update_from_match(self, r: dict[str, Any]) -> None:
        """Update online state from a single completed match record."""
        w = normalize_name(r["winner_name"])
        l = normalize_name(r["loser_name"])
        if not w or not l:
            return
        self.display_name[w] = r["winner_name"]
        self.display_name[l] = r["loser_name"]

        surf = r["surface"] if r["surface"] in ("Hard", "Clay", "Grass") else "Hard"
        is_ind = infer_indoor(r.get("indoor"), r.get("tourney_name", ""), surf)
        env = f"{surf}_{'I' if is_ind else 'O'}" if surf == "Hard" else surf
        dt = r["tourney_date"]
        bo = int(r.get("best_of", 3))
        is_main = bool(r.get("is_main", True))
        lvl = str(r.get("tourney_level", "A"))
        tkey = r.get("tourney_key") or f"{str(r.get('tourney_name', '')).lower().strip()}_{surf.lower()}"
        mu_surf = self.surf_mu_spw[surf] + (0.012 if (surf == "Hard" and is_ind) else 0.0)

        self._init_player(w, surf, env, is_main, r.get("winner_rank"))
        self._init_player(l, surf, env, is_main, r.get("loser_rank"))

        # Update bio & rank snapshots
        if pd.notna(r.get("winner_rank")) and float(r["winner_rank"]) > 0:
            self.player_rank[w] = float(r["winner_rank"])
            self.player_rank_date[w] = dt
        if pd.notna(r.get("loser_rank")) and float(r["loser_rank"]) > 0:
            self.player_rank[l] = float(r["loser_rank"])
            self.player_rank_date[l] = dt
        if pd.notna(r.get("winner_rank_points")) and float(r["winner_rank_points"]) > 0:
            self.player_pts[w] = float(r["winner_rank_points"])
        if pd.notna(r.get("loser_rank_points")) and float(r["loser_rank_points"]) > 0:
            self.player_pts[l] = float(r["loser_rank_points"])
        if pd.notna(r.get("winner_age")):
            self.player_age[w] = (float(r["winner_age"]), dt)
        if pd.notna(r.get("loser_age")):
            self.player_age[l] = (float(r["loser_age"]), dt)
        if pd.notna(r.get("winner_ht")) and float(r["winner_ht"]) > 140:
            self.player_ht[w] = float(r["winner_ht"])
        if pd.notna(r.get("loser_ht")) and float(r["loser_ht"]) > 140:
            self.player_ht[l] = float(r["loser_ht"])
        if isinstance(r.get("winner_hand"), str) and r["winner_hand"] in ("L", "R"):
            self.player_hand[w] = r["winner_hand"]
        if isinstance(r.get("loser_hand"), str) and r["loser_hand"] in ("L", "R"):
            self.player_hand[l] = r["loser_hand"]

        # Inflate RD for inactivity
        rd_w_all, rd_w_s = self._effective_rd(w, surf, dt)
        rd_l_all, rd_l_s = self._effective_rd(l, surf, dt)
        self.rd_all[w], self.rd_surf[w][surf] = rd_w_all, rd_w_s
        self.rd_all[l], self.rd_surf[l][surf] = rd_l_all, rd_l_s

        # Court-speed-adjusted mu
        tn = self.t_speed_n.get(tkey, 0)
        t_bias = self.t_speed_sum.get(tkey, 0.0) / (tn + 60.0) if tn > 0 else 0.0
        mu = mu_surf + t_bias

        # 1. Elo & MOV Elo updates
        lm = LEVEL_K_MULT.get(lvl, 0.60 if not is_main else 1.0)
        if not is_main and lvl in ("G", "M", "A", "P", "PM", "I"):
            lm = 0.78

        kw = lm * (18.0 + 0.14 * self.rd_all[w])
        kl = lm * (18.0 + 0.14 * self.rd_all[l])
        p_w = 1.0 / (1.0 + 10.0 ** ((self.elo_all[l] - self.elo_all[w]) / 400.0))
        self.elo_all[w] += kw * (1.0 - p_w)
        self.elo_all[l] -= kl * (1.0 - p_w)

        kws = lm * (16.0 + 0.14 * self.rd_surf[w][surf])
        kls = lm * (16.0 + 0.14 * self.rd_surf[l][surf])
        p_ws = 1.0 / (1.0 + 10.0 ** ((self.elo_surf[l][surf] - self.elo_surf[w][surf]) / 400.0))
        self.elo_surf[w][surf] += kws * (1.0 - p_ws)
        self.elo_surf[l][surf] -= kls * (1.0 - p_ws)

        p_we = 1.0 / (1.0 + 10.0 ** ((self.elo_env[l][env] - self.elo_env[w][env]) / 400.0))
        self.elo_env[w][env] += kws * (1.0 - p_we)
        self.elo_env[l][env] -= kls * (1.0 - p_we)

        gw, gl, _, _ = parse_game_share(str(r.get("score") or ""))
        if not r.get("is_ret") and (gw + gl) >= 6:
            g_share = gw / (gw + gl)
            mov_target = 0.55 * 1.0 + 0.45 * min(max(0.5 + 1.8 * (g_share - 0.5), 0.15), 1.0)
        else:
            mov_target = 0.80

        pg_w = 1.0 / (1.0 + 10.0 ** ((self.gelo_all[l] - self.gelo_all[w]) / 400.0))
        self.gelo_all[w] += kw * (mov_target - pg_w)
        self.gelo_all[l] -= kl * (mov_target - pg_w)

        pg_ws = 1.0 / (1.0 + 10.0 ** ((self.gelo_surf[l][surf] - self.gelo_surf[w][surf]) / 400.0))
        self.gelo_surf[w][surf] += kws * (mov_target - pg_ws)
        self.gelo_surf[l][surf] -= kls * (mov_target - pg_ws)

        for p in (w, l):
            self.rd_all[p] = max(45.0, self.rd_all[p] * 0.94)
            self.rd_surf[p][surf] = max(55.0, self.rd_surf[p][surf] * 0.94)
            if not hasattr(self, "elo_hist"):
                self.elo_hist = {}
            eh = self.elo_hist.setdefault(p, [])
            eh.append((dt, self.elo_all[p]))
            if len(eh) > 80:
                self.elo_hist[p] = eh[-80:]

        # 2. Serve/Return & Yips updates
        w_svpt, l_svpt = r.get("w_svpt"), r.get("l_svpt")
        if pd.notna(w_svpt) and pd.notna(l_svpt) and w_svpt >= 20 and l_svpt >= 20:
            w_spw = (r["w_1stWon"] + r["w_2ndWon"]) / w_svpt
            l_spw = (r["l_1stWon"] + r["l_2ndWon"]) / l_svpt
            if 0.0 <= w_spw <= 1.0 and 0.0 <= l_spw <= 1.0:
                if is_main:
                    self.t_speed_sum[tkey] = self.t_speed_sum.get(tkey, 0.0) + 0.5 * ((w_spw - mu_surf) + (l_spw - mu_surf))
                    self.t_speed_n[tkey] = self.t_speed_n.get(tkey, 0) + 1

                nw, nl = self.stat_n.get(w, 0), self.stat_n.get(l, 0)
                w_r_pr = self.rpw_slow.get(w, 0.0) * (nw / (nw + 8.0))
                l_r_pr = self.rpw_slow.get(l, 0.0) * (nl / (nl + 8.0))
                w_s_pr = self.spw_slow.get(w, 0.0) * (nw / (nw + 8.0))
                l_s_pr = self.spw_slow.get(l, 0.0) * (nl / (nl + 8.0))

                obs_w_sp = (w_spw - mu) + l_r_pr
                obs_l_rp = (mu - w_spw) + w_s_pr
                obs_l_sp = (l_spw - mu) + w_r_pr
                obs_w_rp = (mu - l_spw) + l_s_pr

                scale = 1.0 if is_main else 0.70
                a_slow, a_fast, a_surf = 0.045 * scale, 0.140 * scale, 0.090 * scale

                self.spw_slow[w] = (1 - a_slow) * self.spw_slow.get(w, 0.0) + a_slow * obs_w_sp
                self.rpw_slow[w] = (1 - a_slow) * self.rpw_slow.get(w, 0.0) + a_slow * obs_w_rp
                self.spw_slow[l] = (1 - a_slow) * self.spw_slow.get(l, 0.0) + a_slow * obs_l_sp
                self.rpw_slow[l] = (1 - a_slow) * self.rpw_slow.get(l, 0.0) + a_slow * obs_l_rp

                self.spw_fast[w] = (1 - a_fast) * self.spw_fast.get(w, 0.0) + a_fast * obs_w_sp
                self.rpw_fast[w] = (1 - a_fast) * self.rpw_fast.get(w, 0.0) + a_fast * obs_w_rp
                self.spw_fast[l] = (1 - a_fast) * self.spw_fast.get(l, 0.0) + a_fast * obs_l_sp
                self.rpw_fast[l] = (1 - a_fast) * self.rpw_fast.get(l, 0.0) + a_fast * obs_l_rp

                self.spw_surf[w][surf] = (1 - a_surf) * self.spw_surf[w].get(surf, 0.0) + a_surf * obs_w_sp
                self.rpw_surf[w][surf] = (1 - a_surf) * self.rpw_surf[w].get(surf, 0.0) + a_surf * obs_w_rp
                self.spw_surf[l][surf] = (1 - a_surf) * self.spw_surf[l].get(surf, 0.0) + a_surf * obs_l_sp
                self.rpw_surf[l][surf] = (1 - a_surf) * self.rpw_surf[l].get(surf, 0.0) + a_surf * obs_l_rp

                self.stat_n[w] = nw + 1
                self.stat_n[l] = nl + 1
                self.stat_ns[w][surf] = self.stat_ns[w].get(surf, 0) + 1
                self.stat_ns[l][surf] = self.stat_ns[l].get(surf, 0) + 1

                # Rolling 8-match SPW volatility & fast DF/2nd-serve yips tracker
                for p, spw_v, svpt, s1in, df_c in (
                    (w, w_spw, w_svpt, r.get("w_1stIn"), r.get("w_df")),
                    (l, l_spw, l_svpt, r.get("l_1stIn"), r.get("l_df")),
                ):
                    self.spw_hist[p] = (self.spw_hist.get(p, []) + [float(spw_v)])[-8:]
                    if pd.notna(s1in) and pd.notna(df_c):
                        s2_att = svpt - s1in
                        if s2_att >= 8:
                            df2 = min(max(df_c / s2_att, 0.0), 0.60)
                            self.df2_fast[p] = 0.75 * self.df2_fast.get(p, self.default_df2) + 0.25 * df2
                            self.df2_slow[p] = 0.95 * self.df2_slow.get(p, self.default_df2) + 0.05 * df2

                if pd.notna(r.get("w_ace")) and pd.notna(r.get("l_ace")):
                    ac = 0.08 * scale
                    self.ace_r[w] = (1 - ac) * self.ace_r.get(w, self.default_ace) + ac * (r["w_ace"] / w_svpt)
                    self.ace_r[l] = (1 - ac) * self.ace_r.get(l, self.default_ace) + ac * (r["l_ace"] / l_svpt)

        # 3. Situational updates
        mins_raw = r.get("minutes")
        mins = float(mins_raw) if pd.notna(mins_raw) and 20 <= float(mins_raw) <= 400 else (100.0 if bo == 3 else 160.0)
        mflag = 1.0 if is_main else 0.0
        for p, won_f in ((w, 1.0), (l, 0.0)):
            self.last_date[p] = dt
            self.last_surf[p] = surf
            self.last_surf_date[p][surf] = dt
            self.recent_matches[p] = [x for x in self.recent_matches.get(p, []) if (dt - x[0]).days <= 30][-15:]
            self.recent_matches[p].append((dt, mins, won_f, mflag))
        if is_main:
            self.h2h[(w, l)] = self.h2h.get((w, l), 0) + 1
        self.last_match_date = dt


def build_feature_table(
    df: pd.DataFrame,
    tour: str,
    markov: FastMarkov,
    min_season: int = 2019,
    seed: int = 42,
) -> tuple[pd.DataFrame, TourStateEngine]:
    """Run strictly chronological walk-forward feature extraction and return (feat_df, final_state)."""
    engine = TourStateEngine(tour)
    rng = np.random.default_rng(seed)
    rows = []

    cols_needed = [
        "season", "is_main", "is_ret", "surface", "indoor", "tourney_name", "tourney_level", "tourney_key",
        "tourney_date", "best_of", "score", "minutes",
        "winner_name", "loser_name", "winner_rank", "loser_rank",
        "winner_rank_points", "loser_rank_points", "winner_age", "loser_age",
        "winner_ht", "loser_ht", "winner_hand", "loser_hand",
        "w_ace", "w_df", "w_svpt", "w_1stIn", "w_1stWon", "w_2ndWon",
        "l_ace", "l_df", "l_svpt", "l_1stIn", "l_1stWon", "l_2ndWon",
    ]
    for r in df[cols_needed].to_dict("records"):
        if r["is_main"] and int(r["season"]) >= min_season:
            w = normalize_name(r["winner_name"])
            l = normalize_name(r["loser_name"])
            flip = rng.random() < 0.5
            if not flip:
                pa, pb, y = w, l, 1
                ra, rb = r["winner_rank"], r["loser_rank"]
                ptsa, ptsb = r["winner_rank_points"], r["loser_rank_points"]
                aga, agb = r["winner_age"], r["loser_age"]
            else:
                pa, pb, y = l, w, 0
                ra, rb = r["loser_rank"], r["winner_rank"]
                ptsa, ptsb = r["loser_rank_points"], r["winner_rank_points"]
                aga, agb = r["loser_age"], r["winner_age"]

            surf = r["surface"] if r["surface"] in ("Hard", "Clay", "Grass") else "Hard"
            ind = infer_indoor(r["indoor"], r["tourney_name"], surf)
            feats, _ = engine.extract_match_features(
                pa, pb, surf, r["tourney_name"], int(r["best_of"]), r["tourney_date"], markov,
                indoor=ind, rank_a=ra, rank_b=rb, pts_a=ptsa, pts_b=ptsb, age_a=aga, age_b=agb,
            )
            feats["season"] = int(r["season"])
            feats["surface"] = surf
            feats["best_of"] = int(r["best_of"])
            feats["is_ret"] = bool(r["is_ret"])
            feats["y"] = y
            rows.append(feats)

        engine.update_from_match(r)

    return pd.DataFrame(rows), engine


class TennisEnsembleModel:
    """Serialized production bundle: fitted EM-BMA ensemble + latest TourStateEngine snapshot."""

    def __init__(self, tour: str):
        self.tour = tour.lower()
        self.feature_cols = ATP_FEATURES if self.tour == "atp" else WTA_FEATURES
        self.models: list[tuple[str, Any]] = []
        self.weights: np.ndarray = np.array([0.60, 0.20, 0.20])
        self.state: TourStateEngine | None = None
        self.val_metrics: dict[str, Any] = {}
        self.built_at: str = ""

    @staticmethod
    def _make_base_models() -> list[tuple[str, Any]]:
        return [
            ("LogReg", make_pipeline(StandardScaler(), LogisticRegression(C=0.15, max_iter=500))),
            ("HistGBDT", HistGradientBoostingClassifier(
                max_iter=250, max_depth=3, learning_rate=0.03,
                min_samples_leaf=60, l2_regularization=10.0, random_state=42,
            )),
            ("MLP", make_pipeline(StandardScaler(), MLPClassifier(
                hidden_layer_sizes=(32, 16), alpha=3.0, max_iter=200,
                early_stopping=True, random_state=42,
            ))),
        ]

    def fit(self, feat_df: pd.DataFrame, state: TourStateEngine, val_season: int = 2025) -> dict[str, Any]:
        """Fit EM-BMA weights on val_season (trained strictly on < val_season), then refit on all."""
        clean = feat_df[~feat_df["is_ret"]].copy()
        tr_val = clean[clean["season"] < val_season]
        va = clean[clean["season"] == val_season]

        val_models = self._make_base_models()
        val_preds = []
        for _, m in val_models:
            m.fit(tr_val[self.feature_cols], tr_val["y"].values)
            val_preds.append(m.predict_proba(va[self.feature_cols])[:, 1])

        self.weights = fit_em_weights(val_preds, va["y"].values)
        p_val = sum(w * p for w, p in zip(self.weights, val_preds))
        y_va = va["y"].values
        self.val_metrics = {
            "val_season": int(val_season),
            "val_n": int(len(y_va)),
            "val_acc": round(float(accuracy_score(y_va, p_val >= 0.5)) * 100.0, 2),
            "val_logloss": round(float(log_loss(y_va, p_val)), 4),
            "val_brier": round(float(brier_score_loss(y_va, p_val)), 4),
            "val_auc": round(float(roc_auc_score(y_va, p_val)), 4),
            "val_ece": round(float(compute_ece(y_va, p_val)), 4),
            "weights": {name: round(float(w), 3) for (name, _), w in zip(val_models, self.weights)},
        }

        # Refit base models on all completed matches
        self.models = self._make_base_models()
        for _, m in self.models:
            m.fit(clean[self.feature_cols], clean["y"].values)
        self.state = state
        return self.val_metrics

    def predict_match(
        self,
        player_a: str,
        player_b: str,
        surface: str,
        tourney_name: str,
        best_of: int,
        match_date: str | pd.Timestamp,
        markov: FastMarkov,
        indoor: int = 0,
    ) -> dict[str, Any]:
        """Predict symmetric win probability (averaging A-vs-B and 1 - B-vs-A for exact symmetry)."""
        assert self.state is not None, "Model must be fitted before predicting."
        dt = pd.Timestamp(match_date)
        ka, known_a = self.state.resolve_player_key(player_a)
        kb, known_b = self.state.resolve_player_key(player_b)

        feats_ab, diag = self.state.extract_match_features(
            ka, kb, surface, tourney_name, best_of, dt, markov, indoor=indoor
        )
        feats_ba, _ = self.state.extract_match_features(
            kb, ka, surface, tourney_name, best_of, dt, markov, indoor=indoor
        )

        X_ab = pd.DataFrame([[feats_ab[c] for c in self.feature_cols]], columns=self.feature_cols)
        X_ba = pd.DataFrame([[feats_ba[c] for c in self.feature_cols]], columns=self.feature_cols)

        p_ab = sum(w * m.predict_proba(X_ab)[0, 1] for w, (_, m) in zip(self.weights, self.models))
        p_ba = sum(w * m.predict_proba(X_ba)[0, 1] for w, (_, m) in zip(self.weights, self.models))
        p_sym = float(np.clip(0.5 * (p_ab + (1.0 - p_ba)), 0.01, 0.99))

        return {
            "win_prob_a": round(p_sym, 4),
            "win_prob_b": round(1.0 - p_sym, 4),
            "fair_ml_a": prob_to_american(p_sym),
            "fair_ml_b": prob_to_american(1.0 - p_sym),
            "known_a": known_a,
            "known_b": known_b,
            **diag,
        }
