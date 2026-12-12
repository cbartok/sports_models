"""
NBA Hybrid Data Layer ("Option A+"):
  - 100% Point-in-Time (zero lookahead leakage) Team Efficiency, Pace & 8 Four Factors
  - Self-Contained Bayesian Player xImpact (Off/Def Box + Shrunk On/Off +/-)
  - Positional 240-Minute Water-Filling Allocator with Playoff Rotation Gate
  - "Only One Ball" Usage Redistribution Damper & Rebound-Size Delta
  - Zero Paid API Keys (stats.nba.com leaguegamelog + ESPN Public NBA JSON API)
"""

import json
import math
import os
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")

NBA_STATS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
    "Referer": "https://www.nba.com/",
    "Origin": "https://www.nba.com",
    "Accept": "application/json",
}

ESPN_NBA_BASE = "https://site.api.espn.com/apis/site/v2/sports/basketball/nba"
NBA_GAMELOG_URL = "https://stats.nba.com/stats/leaguegamelog"

# Altitude HCA boost (Denver ~5,280 ft, Utah ~4,226 ft)
ALTITUDE_BOOST = {
    "DEN": 1.0,
    "UTA": 0.6,
}

# ESPN abbreviation -> NBA Stats canonical 3-letter tricode
ESPN_TO_NBA_ABBR = {
    "GS": "GSW",
    "NO": "NOP",
    "NY": "NYK",
    "SA": "SAS",
    "UTAH": "UTA",
    "WSH": "WAS",
    "PHO": "PHX",
    "BKN": "BKN",
    "BRK": "BKN",
    "CHA": "CHA",
    "CHO": "CHA",
}

# Play probability priors by ESPN injury status
INJURY_PLAY_PROB = {
    "out": 0.0,
    "suspended": 0.0,
    "doubtful": 0.10,
    "questionable": 0.50,
    "day-to-day": 0.50,
    "probable": 0.90,
}

# Replacement-level player priors (pts per 100 possessions relative to league avg)
REPL_OFF = -1.80
REPL_DEF = -1.40
REPL_USG = 0.165
REPL_REB = 0.085


def season_str_from_end_year(end_year: int) -> str:
    """Convert ending season year (e.g., 2026) to NBA Stats string ('2025-26')."""
    return f"{end_year - 1}-{str(end_year)[-2:]}"


def current_nba_season_end_year(dt: datetime | None = None) -> int:
    """Return NBA season ending year for a date (Oct 2026 -> 2027; Mar 2026 -> 2026)."""
    dt = dt or datetime.now(PACIFIC_TZ)
    return dt.year + 1 if dt.month >= 9 else dt.year


def normalize_abbr(abbr: str) -> str:
    a = str(abbr or "").upper().strip()
    return ESPN_TO_NBA_ABBR.get(a, a)


def normalize_name(name: str) -> str:
    """Normalize player names for fuzzy cross-source matching (ESPN <-> NBA Stats)."""
    s = str(name or "").lower().strip()
    for ch in (".", "'", "-", ","):
        s = s.replace(ch, "")
    parts = s.split()
    if parts and parts[-1] in ("jr", "sr", "ii", "iii", "iv"):
        parts = parts[:-1]
    return " ".join(parts)


class NbaDataLayer:
    def __init__(self, cache_dir: str | None = None):
        base_dir = os.path.dirname(os.path.abspath(__file__))
        self.cache_dir = cache_dir or os.path.join(base_dir, "cache")
        os.makedirs(self.cache_dir, exist_ok=True)
        self.session = requests.Session()
        self.session.headers.update(NBA_STATS_HEADERS)

    # ------------------------------------------------------------------
    # 1. Raw Game Log Fetching & Caching (stats.nba.com/stats/leaguegamelog)
    # ------------------------------------------------------------------
    def _fetch_gamelog_raw(self, season_end_year: int, player_or_team: str, season_type: str) -> pd.DataFrame:
        season_str = season_str_from_end_year(season_end_year)
        params = {
            "Counter": 1000,
            "DateFrom": "",
            "DateTo": "",
            "Direction": "ASC",
            "LeagueID": "00",
            "PlayerOrTeam": player_or_team,
            "Season": season_str,
            "SeasonType": season_type,
            "Sorter": "DATE",
        }
        query = urllib.parse.urlencode(params)
        full_url = f"{NBA_GAMELOG_URL}?{query}"
        last_err = None
        for attempt in range(3):
            try:
                req = urllib.request.Request(full_url, headers=NBA_STATS_HEADERS)
                with urllib.request.urlopen(req, timeout=25) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                rs = payload["resultSets"][0]
                df = pd.DataFrame(rs["rowSet"], columns=rs["headers"])
                df["SEASON_END_YEAR"] = season_end_year
                df["IS_PLAYOFFS"] = 1 if season_type == "Playoffs" else 0
                return df
            except Exception as exc:
                last_err = exc
                time.sleep(1.5 * (attempt + 1))
        raise RuntimeError(f"Failed fetching {season_str} {season_type} ({player_or_team}): {last_err}")

    def load_season_logs(
        self,
        season_end_year: int,
        include_playoffs: bool = True,
        force_refresh: bool = False,
    ) -> tuple[pd.DataFrame, pd.DataFrame]:
        """Load (team_logs, player_logs) for a season, caching completed seasons locally."""
        cur_season = current_nba_season_end_year()
        is_completed = season_end_year < cur_season

        t_path = os.path.join(self.cache_dir, f"team_logs_{season_end_year}.csv")
        p_path = os.path.join(self.cache_dir, f"player_logs_{season_end_year}.csv")

        if is_completed and not force_refresh and os.path.exists(t_path) and os.path.exists(p_path):
            return pd.read_csv(t_path, dtype={"GAME_ID": str}), pd.read_csv(p_path, dtype={"GAME_ID": str})

        season_types = ["Regular Season", "Playoffs"] if include_playoffs else ["Regular Season"]
        t_frames, p_frames = [], []
        for st in season_types:
            t_df = self._fetch_gamelog_raw(season_end_year, "T", st)
            if not t_df.empty:
                t_frames.append(t_df)
            time.sleep(0.35)
            p_df = self._fetch_gamelog_raw(season_end_year, "P", st)
            if not p_df.empty:
                p_frames.append(p_df)
            time.sleep(0.35)

        team_df = pd.concat(t_frames, ignore_index=True) if t_frames else pd.DataFrame()
        player_df = pd.concat(p_frames, ignore_index=True) if p_frames else pd.DataFrame()

        if not team_df.empty:
            team_df["GAME_ID"] = team_df["GAME_ID"].astype(str)
            team_df.to_csv(t_path, index=False)
        if not player_df.empty:
            player_df["GAME_ID"] = player_df["GAME_ID"].astype(str)
            player_df.to_csv(p_path, index=False)

        return team_df, player_df

    # ------------------------------------------------------------------
    # 2. Positional 240-Minute Water-Filling Allocator + Usage Damper
    # ------------------------------------------------------------------
    @staticmethod
    def _infer_role_bucket(p_state: dict) -> str:
        """Infer Guard ('G'), Wing ('W'), or Center/Big ('C') from rolling per-100 profile."""
        poss = max(1.0, p_state.get("eff_poss", 0.0))
        reb_100 = (p_state.get("reb_sum", 0.0) / poss) * 100.0
        ast_100 = (p_state.get("ast_sum", 0.0) / poss) * 100.0
        blk_100 = (p_state.get("blk_sum", 0.0) / poss) * 100.0
        if reb_100 >= 12.5 or (reb_100 >= 10.0 and blk_100 >= 1.8):
            return "C"
        if ast_100 >= 6.5 and reb_100 < 9.5:
            return "G"
        return "W"

    @staticmethod
    def _get_player_ratings(p_state: dict | None) -> tuple[float, float, float, float, str]:
        """
        Return Bayesian-regressed (off_impact, def_impact, usg, reb_rate, role)
        per 100 possessions. Low-minute/rookie players shrink toward replacement level.
        """
        if not p_state or p_state.get("eff_poss", 0.0) <= 0:
            return REPL_OFF, REPL_DEF, REPL_USG, REPL_REB, "W"

        poss = p_state["eff_poss"]
        box_prior = 400.0
        pm_prior = 1400.0

        off_box = (p_state["off_box_sum"] + box_prior * REPL_OFF) / (poss + box_prior)
        def_box = (p_state["def_box_sum"] + box_prior * REPL_DEF) / (poss + box_prior)

        # On-court net +/- residual shrunk heavily toward 0
        on_off = p_state["on_off_sum"] / (poss + pm_prior)

        off_imp = 0.72 * off_box + 0.28 * (0.55 * on_off)
        def_imp = 0.65 * def_box + 0.35 * (0.45 * on_off)

        usg = (p_state["usg_num"] + 250.0 * REPL_USG) / (poss + 250.0)
        usg = max(0.08, min(0.42, usg))
        reb_rate = (p_state["reb_foot_sum"] + 250.0 * REPL_REB) / (poss + 250.0)
        role = NbaDataLayer._infer_role_bucket(p_state)
        return off_imp, def_imp, usg, reb_rate, role

    @staticmethod
    def project_rotation_minutes(
        roster_entries: list[dict],
        is_playoffs: bool = False,
    ) -> list[dict]:
        """
        Positional water-filling allocator to exactly 240.0 team minutes.

        Each entry in `roster_entries` has:
          - pid, base_min (prior rolling MPG when active), p_play (0..1),
            off_imp, def_imp, usg, reb_rate, role ('G'/'W'/'C')

        Playoff gate (`is_playoffs=True`):
          - Tightens rotation to top 8: boosts top-5 starters' baseline by +14%
            (cap 42.5 min vs 37.5 regular season) and dampens 9th+ bench players (0.30x).
        """
        if not roster_entries:
            return []

        active = [dict(r) for r in roster_entries if r.get("p_play", 1.0) > 0.01]
        if not active:
            return []

        # Sort by expected healthy role (base_min) descending
        active.sort(key=lambda r: r["base_min"], reverse=True)
        # Keep top 12 candidates
        active = active[:12]

        for rank, r in enumerate(active):
            bm = max(2.0, float(r["base_min"]))
            if is_playoffs:
                if rank < 5:
                    adj_base = bm * 1.14
                    cap = min(42.5, bm + 7.5)
                elif rank < 8:
                    adj_base = bm * 0.96
                    cap = min(35.0, bm + 7.0)
                else:
                    adj_base = bm * 0.30
                    cap = min(18.0, bm + 3.0)
            else:
                if rank < 5:
                    adj_base = bm
                    cap = min(37.5, bm + 4.5)
                elif rank < 9:
                    adj_base = bm
                    cap = min(34.0, bm + 8.5)
                else:
                    adj_base = bm * 0.85
                    cap = min(24.0, bm + 9.0)

            r["proj_min"] = adj_base * float(r["p_play"])
            r["min_cap"] = cap * float(r["p_play"])

        # Track missing minutes by role from injured/resting players
        missing_by_role = defaultdict(float)
        for r in roster_entries:
            if r.get("p_play", 1.0) < 0.99:
                missing_by_role[r.get("role", "W")] += float(r["base_min"]) * (1.0 - float(r["p_play"]))

        # Iterative water-filling up/down to 240.0 minutes
        for _ in range(6):
            total_m = sum(r["proj_min"] for r in active)
            gap = 240.0 - total_m
            if abs(gap) < 0.05:
                break

            if gap > 0:
                # 70% same-role priority, 30% general headroom
                weights = []
                for r in active:
                    headroom = max(0.0, r["min_cap"] - r["proj_min"])
                    if headroom <= 0.01:
                        weights.append(0.0)
                        continue
                    role_bonus = 1.0 + 1.5 * (missing_by_role.get(r["role"], 0.0) / 48.0)
                    weights.append(headroom * role_bonus)
                w_sum = sum(weights)
                if w_sum <= 1e-6:
                    # Fallback: proportionally lift all active players
                    scale = 240.0 / max(1.0, total_m)
                    for r in active:
                        r["proj_min"] *= scale
                    break
                for r, w in zip(active, weights):
                    if w > 0:
                        add = min(r["min_cap"] - r["proj_min"], gap * (w / w_sum))
                        r["proj_min"] += add
            else:
                # Excess minutes (> 240): shave from deep bench (ranks 8+) first,
                # then secondary bench (ranks 5-7), before touching top-5 starters
                excess = total_m - 240.0
                # Pass 1: deep bench (ranks 8..11) down to 0
                if excess > 0.05 and len(active) > 8:
                    deep = active[8:]
                    deep_sum = sum(r["proj_min"] for r in deep)
                    if deep_sum > 0:
                        cut = min(excess, deep_sum)
                        for r in deep:
                            r["proj_min"] -= cut * (r["proj_min"] / deep_sum)
                        excess -= cut
                # Pass 2: secondary bench (ranks 5..7) down to 60% of current
                if excess > 0.05 and len(active) > 5:
                    mid = active[5:8]
                    mid_room = [0.40 * r["proj_min"] for r in mid]
                    room_sum = sum(mid_room)
                    if room_sum > 0:
                        cut = min(excess, room_sum)
                        for r, rm in zip(mid, mid_room):
                            r["proj_min"] -= cut * (rm / room_sum)
                        excess -= cut
                # Pass 3: if still > 240, proportionally scale all remaining
                if excess > 0.05:
                    cur_tot = sum(r["proj_min"] for r in active)
                    scale = 240.0 / max(1.0, cur_tot)
                    for r in active:
                        r["proj_min"] *= scale
                break

        return active

    @staticmethod
    def aggregate_lineup_talent(
        allocated: list[dict],
        season_avg_usg: float = 0.96,
    ) -> tuple[float, float, float, float]:
        """
        Convert 240-minute rotation into team (off_talent, def_talent, reb_footprint, active_usg)
        applying the "Only One Ball" usage redistribution damper on offense.
        """
        if not allocated:
            return 5.0 * REPL_OFF, 5.0 * REPL_DEF, 5.0 * REPL_REB, 5.0 * REPL_USG, 0.0

        total_m = max(1.0, sum(r["proj_min"] for r in allocated))
        off_raw = 0.0
        def_raw = 0.0
        reb_foot = 0.0
        active_usg = 0.0

        for r in allocated:
            w = (r["proj_min"] / total_m) * 5.0  # sums to 5.0 on-court spots
            off_raw += w * r["off_imp"]
            def_raw += w * r["def_imp"]
            reb_foot += w * r["reb_rate"]
            active_usg += w * r["usg"]

        # "Only One Ball" Usage Redistribution Damper:
        # When a high-usage star sits, remaining creators absorb possessions (softening the linear drop)
        # while paying a convex efficiency tax as usage load piles up (severe when 2+ creators sit).
        usg_gap = max(0.0, season_avg_usg - active_usg)
        if usg_gap > 0.005:
            # Top 3 remaining active creators' average offensive impact
            top_creators = sorted(allocated, key=lambda r: r["usg"] * r["proj_min"], reverse=True)[:3]
            creator_off = float(np.mean([r["off_imp"] for r in top_creators])) if top_creators else 0.0
            possession_cushion = 0.35 * usg_gap * max(0.0, creator_off) * 5.0
            efficiency_tax = 5.5 * usg_gap + 22.0 * (usg_gap ** 2)
            off_adj = off_raw + possession_cushion - efficiency_tax
        else:
            off_adj = off_raw

        return off_adj, def_raw, reb_foot, active_usg, usg_gap

    # ------------------------------------------------------------------
    # 3. Point-in-Time Historical Feature Builder (Zero Leakage — V2)
    # ------------------------------------------------------------------
    def build_historical_dataset(
        self,
        seasons: list[int],
        output_csv: str | None = None,
        include_playoffs: bool = True,
        return_state: bool = False,
    ):
        """
        Walk chronologically through `seasons`, computing strictly point-in-time:
          - Opponent-adjusted Team Off/Def Efficiency, Pace, SOS, 3PAr, and 8 Four Factors
          - Era-normalized Bayesian Player xImpact (Off/Def Box + Shrunk On/Off +/-)
          - Active 240-min Talent, Usage Gap & Availability Deltas (with Playoff Rotation Gate)
          - Rest, B2B, 3-in-4, and Altitude/Team HCA
        """
        team_frames, player_frames = [], []
        for yr in sorted(seasons):
            print(f"Loading NBA {season_str_from_end_year(yr)} logs...")
            t_df, p_df = self.load_season_logs(yr, include_playoffs=include_playoffs)
            if not t_df.empty:
                team_frames.append(t_df)
            if not p_df.empty:
                player_frames.append(p_df)

        all_t = pd.concat(team_frames, ignore_index=True)
        all_p = pd.concat(player_frames, ignore_index=True)

        all_t["GAME_DATE_DT"] = pd.to_datetime(all_t["GAME_DATE"])
        all_p["GAME_DATE_DT"] = pd.to_datetime(all_p["GAME_DATE"])

        # Pair home vs away rows by GAME_ID
        all_t["IS_HOME"] = all_t["MATCHUP"].str.contains(r" vs\. ", regex=True)
        home_t = all_t[all_t["IS_HOME"]].copy()
        away_t = all_t[~all_t["IS_HOME"]].copy()

        games = home_t.merge(
            away_t,
            on=["GAME_ID", "GAME_DATE", "GAME_DATE_DT", "SEASON_END_YEAR", "IS_PLAYOFFS"],
            suffixes=("_H", "_A"),
        )
        games = games.sort_values(["GAME_DATE_DT", "GAME_ID"]).reset_index(drop=True)

        # Group player box logs by (GAME_ID, TEAM_ID) for O(1) lookup
        p_groups = {}
        for (gid, tid), grp in all_p.groupby(["GAME_ID", "TEAM_ID"], sort=False):
            p_groups[(gid, int(tid))] = grp.to_dict("records")

        # Persistent rolling state across seasons (with offseason decay)
        team_state: dict[int, dict] = {}
        player_state: dict[int, dict] = {}
        team_roster_hist: dict[int, dict[int, float]] = defaultdict(dict)
        team_dates: dict[int, list[pd.Timestamp]] = defaultdict(list)

        # Dynamic era-adjusted league rolling baselines
        lg_ortg = 110.5
        lg_pace = 99.5
        lg_pts_per_tsa = 1.12
        lg_efg = 0.525
        lg_tov = 0.135
        lg_orb = 0.230
        lg_ftr = 0.255
        lg_3par = 0.365

        def _default_team_state():
            return {
                "gp": 0.0,
                "eff_w": 0.0,
                "recent_w": 0.0,
                "recent_net": 0.0,
                "adj_off": lg_ortg,
                "adj_def": lg_ortg,
                "pace": lg_pace,
                "sos": 0.0,
                "off_efg": lg_efg,
                "def_efg": lg_efg,
                "off_tov": lg_tov,
                "def_tov": lg_tov,
                "off_orb": lg_orb,
                "def_orb": lg_orb,
                "off_ftr": lg_ftr,
                "def_ftr": lg_ftr,
                "off_3par": lg_3par,
                "def_3par": lg_3par,
                "avg_off_talent": 0.0,
                "avg_def_talent": 0.0,
                "avg_reb_foot": 5.0 * REPL_REB,
                "avg_usg": 0.96,
                "talent_w": 0.0,
                "abbr": "",
            }

        prev_season = None
        rows = []

        for row in games.itertuples(index=False):
            yr = int(row.SEASON_END_YEAR)
            if prev_season is not None and yr != prev_season:
                for tid, ts in team_state.items():
                    ts["eff_w"] = min(6.0, ts["eff_w"] * 0.35)
                    ts["recent_w"] = min(2.0, ts["recent_w"] * 0.25)
                    ts["recent_net"] *= 0.35
                    ts["adj_off"] = lg_ortg + 0.55 * (ts["adj_off"] - lg_ortg)
                    ts["adj_def"] = lg_ortg + 0.55 * (ts["adj_def"] - lg_ortg)
                    ts["off_efg"] = lg_efg + 0.45 * (ts["off_efg"] - lg_efg)
                    ts["def_efg"] = lg_efg + 0.45 * (ts["def_efg"] - lg_efg)
                    ts["off_tov"] = lg_tov + 0.45 * (ts["off_tov"] - lg_tov)
                    ts["def_tov"] = lg_tov + 0.45 * (ts["def_tov"] - lg_tov)
                    ts["off_orb"] = lg_orb + 0.45 * (ts["off_orb"] - lg_orb)
                    ts["def_orb"] = lg_orb + 0.45 * (ts["def_orb"] - lg_orb)
                    ts["off_ftr"] = lg_ftr + 0.45 * (ts["off_ftr"] - lg_ftr)
                    ts["def_ftr"] = lg_ftr + 0.45 * (ts["def_ftr"] - lg_ftr)
                    ts["off_3par"] = lg_3par + 0.45 * (ts["off_3par"] - lg_3par)
                    ts["def_3par"] = lg_3par + 0.45 * (ts["def_3par"] - lg_3par)
                    ts["sos"] *= 0.25
                    ts["talent_w"] = min(4.0, ts["talent_w"] * 0.30)
                    ts["gp"] = 0.0
                for pid, ps in player_state.items():
                    for k in ("eff_poss", "off_box_sum", "def_box_sum", "on_off_sum", "usg_num", "reb_foot_sum", "reb_sum", "ast_sum", "blk_sum"):
                        ps[k] *= 0.65
                for tid in list(team_roster_hist.keys()):
                    for pid in list(team_roster_hist[tid].keys()):
                        team_roster_hist[tid][pid] *= 0.85
                team_dates.clear()
            prev_season = yr

            gid = row.GAME_ID
            gdate = row.GAME_DATE_DT
            is_po = int(row.IS_PLAYOFFS)
            h_tid, a_tid = int(row.TEAM_ID_H), int(row.TEAM_ID_A)
            h_abbr, a_abbr = normalize_abbr(row.TEAM_ABBREVIATION_H), normalize_abbr(row.TEAM_ABBREVIATION_A)

            if h_tid not in team_state:
                team_state[h_tid] = _default_team_state()
            if a_tid not in team_state:
                team_state[a_tid] = _default_team_state()
            team_state[h_tid]["abbr"] = h_abbr
            team_state[a_tid]["abbr"] = a_abbr

            h_ts, a_ts = team_state[h_tid], team_state[a_tid]

            # --- Schedule & Rest ---
            def _rest_features(tid: int):
                prev_dates = team_dates[tid]
                if not prev_dates:
                    return 3, 0, 0
                days_rest = int((gdate - prev_dates[-1]).days)
                b2b = 1 if days_rest == 1 else 0
                recent_3d = sum(1 for d in prev_dates[-4:] if 1 <= (gdate - d).days <= 3)
                three_in_four = 1 if recent_3d >= 2 else 0
                return min(days_rest, 5), b2b, three_in_four

            h_rest, h_b2b, h_3in4 = _rest_features(h_tid)
            a_rest, a_b2b, a_3in4 = _rest_features(a_tid)
            rest_diff = max(-3, min(3, h_rest - a_rest))
            alt_hca = ALTITUDE_BOOST.get(h_abbr, 0.0) * (1.35 if a_b2b else 1.0)

            # --- Active Roster & 240-Min Projection (STRICTLY PRE-GAME RATINGS & PRIOR MPG) ---
            h_players_box = p_groups.get((gid, h_tid), [])
            a_players_box = p_groups.get((gid, a_tid), [])

            def _evaluate_active_roster(tid: int, box_recs: list[dict], ts: dict):
                active_pids = {int(r["PLAYER_ID"]) for r in box_recs if float(r.get("MIN") or 0) > 0}
                entries = []
                known_pids = set(team_roster_hist[tid].keys()) | active_pids
                for pid in known_pids:
                    is_active = pid in active_pids
                    ps_cur = player_state.get(pid)
                    if not is_active:
                        if not ps_cur or ps_cur.get("team_id") != tid or ps_cur.get("last_season") != yr:
                            continue
                    prior_mpg = team_roster_hist[tid].get(pid, 10.0 if is_active else 0.0)
                    if not is_active and prior_mpg < 8.0:
                        continue
                    off_i, def_i, usg, reb_r, role = self._get_player_ratings(ps_cur)
                    entries.append({
                        "pid": pid,
                        "base_min": max(4.0, prior_mpg),
                        "p_play": 1.0 if is_active else 0.0,
                        "off_imp": off_i,
                        "def_imp": def_i,
                        "usg": usg,
                        "reb_rate": reb_r,
                        "role": role,
                    })
                allocated = self.project_rotation_minutes(entries, is_playoffs=bool(is_po))
                return self.aggregate_lineup_talent(allocated, season_avg_usg=ts["avg_usg"])

            h_off_tal, h_def_tal, h_reb_foot, h_act_usg, h_usg_gap = _evaluate_active_roster(h_tid, h_players_box, h_ts)
            a_off_tal, a_def_tal, a_reb_foot, a_act_usg, a_usg_gap = _evaluate_active_roster(a_tid, a_players_box, a_ts)

            h_delta_scale = min(1.0, h_ts["talent_w"] / 4.0)
            a_delta_scale = min(1.0, a_ts["talent_w"] / 4.0)

            h_off_delta = h_delta_scale * (h_off_tal - h_ts["avg_off_talent"])
            h_def_delta = h_delta_scale * (h_def_tal - h_ts["avg_def_talent"])
            a_off_delta = a_delta_scale * (a_off_tal - a_ts["avg_off_talent"])
            a_def_delta = a_delta_scale * (a_def_tal - a_ts["avg_def_talent"])

            net_talent_diff = (h_off_tal + h_def_tal) - (a_off_tal + a_def_tal)
            net_avail_delta_diff = (h_off_delta + h_def_delta) - (a_off_delta + a_def_delta)
            usg_gap_diff = (a_delta_scale * a_usg_gap) - (h_delta_scale * h_usg_gap)  # positive = away missing more usage

            # Expected Pace & Opponent-Adjusted Four-Factor Matchup Differentials
            exp_pace = 0.5 * (h_ts["pace"] + a_ts["pace"])
            h_net_rating = h_ts["adj_off"] - h_ts["adj_def"]
            a_net_rating = a_ts["adj_off"] - a_ts["adj_def"]

            # Scheme / Four Factors matchup edges (all opponent-adjusted!)
            efg_matchup_diff = (h_ts["off_efg"] + a_ts["def_efg"]) - (a_ts["off_efg"] + h_ts["def_efg"])
            tov_matchup_diff = (a_ts["off_tov"] + h_ts["def_tov"]) - (h_ts["off_tov"] + a_ts["def_tov"])
            orb_matchup_diff = (h_ts["off_orb"] - a_ts["def_orb"]) - (a_ts["off_orb"] - h_ts["def_orb"])
            ftr_matchup_diff = (h_ts["off_ftr"] + a_ts["def_ftr"]) - (a_ts["off_ftr"] + h_ts["def_ftr"])
            three_par_matchup_diff = (h_ts["off_3par"] + a_ts["def_3par"]) - (a_ts["off_3par"] + h_ts["def_3par"])

            result = float(row.PTS_H) - float(row.PTS_A)

            rows.append({
                "game_id": gid,
                "date": row.GAME_DATE,
                "year": yr,
                "is_playoffs": is_po,
                "home_team": h_abbr,
                "away_team": a_abbr,
                "home_gp": int(h_ts["gp"]),
                "away_gp": int(a_ts["gp"]),
                "result": result,
                # Context & Schedule
                "altitude_hca": round(alt_hca, 3),
                "home_b2b": h_b2b,
                "away_b2b": a_b2b,
                "home_3in4": h_3in4,
                "away_3in4": a_3in4,
                "rest_diff": rest_diff,
                # Macro Team Baseline (Opponent-Adjusted)
                "home_off_vs_away_def": round((h_ts["adj_off"] - lg_ortg) + (a_ts["adj_def"] - lg_ortg), 4),
                "away_off_vs_home_def": round((a_ts["adj_off"] - lg_ortg) + (h_ts["adj_def"] - lg_ortg), 4),
                "net_rating_diff": round(h_net_rating - a_net_rating, 4),
                "recent_net_rating_diff": round(h_ts["recent_net"] - a_ts["recent_net"], 4),
                "sos_diff": round(h_ts["sos"] - a_ts["sos"], 4),
                "expected_pace": round(exp_pace - lg_pace, 4),
                # MLB-Style Active Player Talent & Availability Deltas
                "net_talent_diff": round(net_talent_diff, 4),
                "playoff_talent_interaction": round(is_po * net_talent_diff, 4),
                "net_avail_delta_diff": round(net_avail_delta_diff, 4),
                "home_off_delta": round(h_off_delta, 4),
                "home_def_delta": round(h_def_delta, 4),
                "away_off_delta": round(a_off_delta, 4),
                "away_def_delta": round(a_def_delta, 4),
                "usg_gap_diff": round(usg_gap_diff * 100.0, 4),
                # CBB-Style Opponent-Adjusted 8 Four Factors + 3PAr Scheme Matchups
                "efg_matchup_diff": round(efg_matchup_diff * 100.0, 4),
                "tov_matchup_diff": round(tov_matchup_diff * 100.0, 4),
                "orb_matchup_diff": round(orb_matchup_diff * 100.0, 4),
                "ftr_matchup_diff": round(ftr_matchup_diff * 100.0, 4),
                "three_par_matchup_diff": round(three_par_matchup_diff * 100.0, 4),
            })

            # ==============================================================
            # POST-GAME STATE UPDATES (strictly after features are recorded!)
            # ==============================================================
            poss_h = row.FGA_H + 0.44 * row.FTA_H - row.OREB_H + row.TOV_H
            poss_a = row.FGA_A + 0.44 * row.FTA_A - row.OREB_A + row.TOV_A
            game_poss = max(60.0, 0.5 * (poss_h + poss_a))

            game_min_h = max(240.0, float(row.MIN_H))
            pace_48 = game_poss * (240.0 / game_min_h)

            ortg_h = 100.0 * float(row.PTS_H) / game_poss
            ortg_a = 100.0 * float(row.PTS_A) / game_poss

            # Raw game Four Factors & 3PAr
            efg_h = (row.FGM_H + 0.5 * row.FG3M_H) / max(1.0, row.FGA_H)
            efg_a = (row.FGM_A + 0.5 * row.FG3M_A) / max(1.0, row.FGA_A)
            tov_h = row.TOV_H / game_poss
            tov_a = row.TOV_A / game_poss
            orb_h = row.OREB_H / max(1.0, row.OREB_H + row.DREB_A)
            orb_a = row.OREB_A / max(1.0, row.OREB_A + row.DREB_H)
            ftr_h = row.FTA_H / max(1.0, row.FGA_H)
            ftr_a = row.FTA_A / max(1.0, row.FGA_A)
            tpar_h = row.FG3A_H / max(1.0, row.FGA_H)
            tpar_a = row.FG3A_A / max(1.0, row.FGA_A)

            # Opponent-adjusted single-game Off/Def ratings & Four Factors
            adj_ortg_h = ortg_h - (a_ts["adj_def"] - lg_ortg)
            adj_drtg_h = ortg_a - (a_ts["adj_off"] - lg_ortg)
            adj_ortg_a = ortg_a - (h_ts["adj_def"] - lg_ortg)
            adj_drtg_a = ortg_h - (h_ts["adj_off"] - lg_ortg)

            adj_oefg_h = efg_h - (a_ts["def_efg"] - lg_efg)
            adj_defg_h = efg_a - (a_ts["off_efg"] - lg_efg)
            adj_oefg_a = efg_a - (h_ts["def_efg"] - lg_efg)
            adj_defg_a = efg_h - (h_ts["off_efg"] - lg_efg)

            adj_otov_h = tov_h - (a_ts["def_tov"] - lg_tov)
            adj_dtov_h = tov_a - (a_ts["off_tov"] - lg_tov)
            adj_otov_a = tov_a - (h_ts["def_tov"] - lg_tov)
            adj_dtov_a = tov_h - (h_ts["off_tov"] - lg_tov)

            adj_oorb_h = orb_h - (a_ts["def_orb"] - lg_orb)
            adj_dorb_h = orb_a - (a_ts["off_orb"] - lg_orb)
            adj_oorb_a = orb_a - (h_ts["def_orb"] - lg_orb)
            adj_dorb_a = orb_h - (h_ts["off_orb"] - lg_orb)

            adj_oftr_h = ftr_h - (a_ts["def_ftr"] - lg_ftr)
            adj_dftr_h = ftr_a - (a_ts["off_ftr"] - lg_ftr)
            adj_oftr_a = ftr_a - (h_ts["def_ftr"] - lg_ftr)
            adj_dftr_a = ftr_h - (h_ts["off_ftr"] - lg_ftr)

            adj_o3p_h = tpar_h - (a_ts["def_3par"] - lg_3par)
            adj_d3p_h = tpar_a - (a_ts["off_3par"] - lg_3par)
            adj_o3p_a = tpar_a - (h_ts["def_3par"] - lg_3par)
            adj_d3p_a = tpar_h - (h_ts["off_3par"] - lg_3par)

            # Update dynamic era-adjusted league baselines
            lg_alpha = 0.003
            tsa_tot = (row.FGA_H + 0.44 * row.FTA_H) + (row.FGA_A + 0.44 * row.FTA_A)
            game_pts_per_tsa = (float(row.PTS_H) + float(row.PTS_A)) / max(1.0, tsa_tot)
            lg_pts_per_tsa = (1 - lg_alpha) * lg_pts_per_tsa + lg_alpha * game_pts_per_tsa
            lg_ortg = (1 - lg_alpha) * lg_ortg + lg_alpha * (0.5 * (ortg_h + ortg_a))
            lg_pace = (1 - lg_alpha) * lg_pace + lg_alpha * pace_48
            lg_efg = (1 - lg_alpha) * lg_efg + lg_alpha * (0.5 * (efg_h + efg_a))
            lg_tov = (1 - lg_alpha) * lg_tov + lg_alpha * (0.5 * (tov_h + tov_a))
            lg_orb = (1 - lg_alpha) * lg_orb + lg_alpha * (0.5 * (orb_h + orb_a))
            lg_ftr = (1 - lg_alpha) * lg_ftr + lg_alpha * (0.5 * (ftr_h + ftr_a))
            lg_3par = (1 - lg_alpha) * lg_3par + lg_alpha * (0.5 * (tpar_h + tpar_a))

            # Update both teams' exponentially-decayed rolling states (hl ~ 15 games)
            decay = 0.955
            for ts, adj_o, adj_d, opp_net, o_efg, d_efg, o_tov, d_tov, o_orb, d_orb, o_ftr, d_ftr, o_3p, d_3p, o_tal, d_tal, r_ft, u_act in [
                (h_ts, adj_ortg_h, adj_drtg_h, a_net_rating, adj_oefg_h, adj_defg_h, adj_otov_h, adj_dtov_h, adj_oorb_h, adj_dorb_h, adj_oftr_h, adj_dftr_h, adj_o3p_h, adj_d3p_h, h_off_tal, h_def_tal, h_reb_foot, h_act_usg),
                (a_ts, adj_ortg_a, adj_drtg_a, h_net_rating, adj_oefg_a, adj_defg_a, adj_otov_a, adj_dtov_a, adj_oorb_a, adj_dorb_a, adj_oftr_a, adj_dftr_a, adj_o3p_a, adj_d3p_a, a_off_tal, a_def_tal, a_reb_foot, a_act_usg),
            ]:
                w_old = ts["eff_w"] * decay
                w_new = w_old + 1.0
                alpha = 1.0 / w_new
                ts["adj_off"] = (1 - alpha) * ts["adj_off"] + alpha * adj_o
                ts["adj_def"] = (1 - alpha) * ts["adj_def"] + alpha * adj_d
                ts["pace"] = (1 - alpha) * ts["pace"] + alpha * pace_48
                ts["sos"] = (1 - alpha) * ts["sos"] + alpha * opp_net
                ts["off_efg"] = (1 - alpha) * ts["off_efg"] + alpha * o_efg
                ts["def_efg"] = (1 - alpha) * ts["def_efg"] + alpha * d_efg
                ts["off_tov"] = (1 - alpha) * ts["off_tov"] + alpha * o_tov
                ts["def_tov"] = (1 - alpha) * ts["def_tov"] + alpha * d_tov
                ts["off_orb"] = (1 - alpha) * ts["off_orb"] + alpha * o_orb
                ts["def_orb"] = (1 - alpha) * ts["def_orb"] + alpha * d_orb
                ts["off_ftr"] = (1 - alpha) * ts["off_ftr"] + alpha * o_ftr
                ts["def_ftr"] = (1 - alpha) * ts["def_ftr"] + alpha * d_ftr
                ts["off_3par"] = (1 - alpha) * ts["off_3par"] + alpha * o_3p
                ts["def_3par"] = (1 - alpha) * ts["def_3par"] + alpha * d_3p
                ts["eff_w"] = w_new
                ts["gp"] += 1.0

                rw_old = ts["recent_w"] * 0.85
                rw_new = rw_old + 1.0
                r_alpha = 1.0 / rw_new
                ts["recent_net"] = (1 - r_alpha) * ts["recent_net"] + r_alpha * (adj_o - adj_d)
                ts["recent_w"] = rw_new

                tw_old = ts["talent_w"] * decay
                tw_new = tw_old + 1.0
                t_alpha = 1.0 / tw_new
                ts["avg_off_talent"] = (1 - t_alpha) * ts["avg_off_talent"] + t_alpha * o_tal
                ts["avg_def_talent"] = (1 - t_alpha) * ts["avg_def_talent"] + t_alpha * d_tal
                ts["avg_reb_foot"] = (1 - t_alpha) * ts["avg_reb_foot"] + t_alpha * r_ft
                ts["avg_usg"] = (1 - t_alpha) * ts["avg_usg"] + t_alpha * u_act
                ts["talent_w"] = tw_new

            team_dates[h_tid].append(gdate)
            team_dates[a_tid].append(gdate)

            # Update player Bayesian xImpact with era-normalized TS% & team-sum centering
            h_team_off_margin = adj_ortg_h - lg_ortg
            h_team_def_margin = lg_ortg - adj_drtg_h
            a_team_off_margin = adj_ortg_a - lg_ortg
            a_team_def_margin = lg_ortg - adj_drtg_a
            h_game_net = ortg_h - ortg_a
            a_game_net = ortg_a - ortg_h

            for tid, box_recs, t_off_m, t_def_m, t_net_g, t_min_tot in [
                (h_tid, h_players_box, h_team_off_margin, h_team_def_margin, h_game_net, game_min_h),
                (a_tid, a_players_box, a_team_off_margin, a_team_def_margin, a_game_net, max(240.0, float(row.MIN_A))),
            ]:
                # First pass: compute raw per-100 box values for team-sum centering
                parsed_recs = []
                w_off_sum, w_def_sum, w_min_sum = 0.0, 0.0, 0.0
                for rec in box_recs:
                    p_min = float(rec.get("MIN") or 0.0)
                    if p_min <= 0.5:
                        continue
                    p_poss = max(1.0, (p_min / t_min_tot) * 5.0 * game_poss)
                    pts = float(rec.get("PTS") or 0.0)
                    fga = float(rec.get("FGA") or 0.0)
                    fg3m = float(rec.get("FG3M") or 0.0)
                    fta = float(rec.get("FTA") or 0.0)
                    oreb = float(rec.get("OREB") or 0.0)
                    dreb = float(rec.get("DREB") or 0.0)
                    ast = float(rec.get("AST") or 0.0)
                    stl = float(rec.get("STL") or 0.0)
                    blk = float(rec.get("BLK") or 0.0)
                    tov = float(rec.get("TOV") or 0.0)
                    pf = float(rec.get("PF") or 0.0)
                    pm = float(rec.get("PLUS_MINUS") or 0.0)

                    tsa = fga + 0.44 * fta
                    scoring_val = (pts - 0.91 * lg_pts_per_tsa * tsa) + 0.15 * fg3m
                    raw_off = ((scoring_val + 0.65 * ast + 0.45 * oreb - 0.90 * tov) / p_poss) * 100.0
                    raw_def = ((1.35 * stl + 0.85 * blk + 0.24 * dreb - 0.30 * pf) / p_poss) * 100.0

                    w_off_sum += p_min * raw_off
                    w_def_sum += p_min * raw_def
                    w_min_sum += p_min
                    parsed_recs.append((rec, p_min, p_poss, fga, fta, oreb, dreb, ast, blk, tov, pm, raw_off, raw_def))

                if w_min_sum <= 0:
                    continue
                team_raw_off_avg = w_off_sum / w_min_sum
                team_raw_def_avg = w_def_sum / w_min_sum
                # Center so the team's 5-man minutes-weighted average matches opponent-adjusted team margin / 5
                off_shift = (t_off_m / 5.0) - team_raw_off_avg
                def_shift = (t_def_m / 5.0) - team_raw_def_avg

                for rec, p_min, p_poss, fga, fta, oreb, dreb, ast, blk, tov, pm, raw_off, raw_def in parsed_recs:
                    pid = int(rec["PLAYER_ID"])
                    off_box_100 = max(-18.0, min(18.0, raw_off + 0.55 * off_shift))
                    def_box_100 = max(-12.0, min(12.0, raw_def + 0.70 * def_shift))

                    pm_100 = (pm / p_poss) * 100.0
                    on_off_100 = max(-20.0, min(20.0, pm_100 - t_net_g))

                    usg_events = fga + 0.44 * fta + tov
                    reb_foot_events = oreb + 0.70 * dreb

                    ps = player_state.get(pid)
                    if ps is None:
                        ps = {
                            "name": rec.get("PLAYER_NAME", ""),
                            "team_id": tid,
                            "eff_poss": 0.0,
                            "off_box_sum": 0.0,
                            "def_box_sum": 0.0,
                            "on_off_sum": 0.0,
                            "usg_num": 0.0,
                            "reb_foot_sum": 0.0,
                            "reb_sum": 0.0,
                            "ast_sum": 0.0,
                            "blk_sum": 0.0,
                        }
                        player_state[pid] = ps

                    p_dec = 0.986
                    prev_tid = ps.get("team_id")
                    ps["name"] = rec.get("PLAYER_NAME", ps["name"])
                    ps["team_id"] = tid
                    ps["last_season"] = yr
                    ps["eff_poss"] = ps["eff_poss"] * p_dec + p_poss
                    ps["off_box_sum"] = ps["off_box_sum"] * p_dec + off_box_100 * p_poss
                    ps["def_box_sum"] = ps["def_box_sum"] * p_dec + def_box_100 * p_poss
                    ps["on_off_sum"] = ps["on_off_sum"] * p_dec + on_off_100 * p_poss
                    ps["usg_num"] = ps["usg_num"] * p_dec + usg_events
                    ps["reb_foot_sum"] = ps["reb_foot_sum"] * p_dec + reb_foot_events
                    ps["reb_sum"] = ps["reb_sum"] * p_dec + (oreb + dreb)
                    ps["ast_sum"] = ps["ast_sum"] * p_dec + ast
                    ps["blk_sum"] = ps["blk_sum"] * p_dec + blk

                    # Evict from previous team's rotation history on trade / signing
                    if prev_tid is not None and prev_tid != tid:
                        team_roster_hist[prev_tid].pop(pid, None)
                    for other_tid, mp in team_roster_hist.items():
                        if other_tid != tid and pid in mp:
                            mp.pop(pid, None)

                    old_mpg = team_roster_hist[tid].get(pid)
                    team_roster_hist[tid][pid] = p_min if old_mpg is None else (0.84 * old_mpg + 0.16 * p_min)

        df = pd.DataFrame(rows)
        if output_csv:
            df.to_csv(output_csv, index=False)
            print(f"Saved {len(df)} NBA historical games to {output_csv}")

        if return_state:
            last_date = str(games["GAME_DATE"].max()) if not games.empty else ""
            processed = [
                f"{r.GAME_DATE}|{normalize_abbr(r.TEAM_ABBREVIATION_H)}|{normalize_abbr(r.TEAM_ABBREVIATION_A)}"
                for r in games.tail(400).itertuples(index=False)
            ]
            state = {
                "team_state": team_state,
                "player_state": player_state,
                "team_roster_hist": team_roster_hist,
                "team_dates": team_dates,
                "lg_ortg": lg_ortg,
                "lg_pace": lg_pace,
                "lg_pts_per_tsa": lg_pts_per_tsa,
                "lg_efg": lg_efg,
                "lg_tov": lg_tov,
                "lg_orb": lg_orb,
                "lg_ftr": lg_ftr,
                "lg_3par": lg_3par,
                "last_synced_date": last_date,
                "season_end_year": int(prev_season) if prev_season else current_nba_season_end_year(),
                "processed_games": processed,
            }
            return df, state
        return df

    # ------------------------------------------------------------------
    # 4. Live ESPN Schedule, DraftKings Spreads, Injuries & Starters
    # ------------------------------------------------------------------
    def fetch_espn_scoreboard(self, target_date: str | None = None) -> list[dict]:
        """Fetch NBA games + DraftKings spreads from ESPN Public JSON API."""
        if target_date:
            d_str = pd.to_datetime(target_date).strftime("%Y%m%d")
        else:
            d_str = datetime.now(PACIFIC_TZ).strftime("%Y%m%d")

        url = f"{ESPN_NBA_BASE}/scoreboard?dates={d_str}"
        resp = self.session.get(url, timeout=15)
        resp.raise_for_status()
        data = resp.json()

        games = []
        for ev in data.get("events", []):
            comp = ev["competitions"][0]
            comps = comp.get("competitors", [])
            home_c = next((c for c in comps if c.get("homeAway") == "home"), None)
            away_c = next((c for c in comps if c.get("homeAway") == "away"), None)
            if not home_c or not away_c:
                continue

            h_abbr = normalize_abbr(home_c["team"].get("abbreviation", ""))
            a_abbr = normalize_abbr(away_c["team"].get("abbreviation", ""))

            # Parse spread in repo convention: positive = HOME favored
            spread = None
            odds_list = comp.get("odds", [])
            if odds_list:
                o0 = odds_list[0]
                if o0.get("spread") is not None:
                    # ESPN `spread` is negative when home is favored, so negate it
                    try:
                        spread = -float(o0["spread"])
                    except (TypeError, ValueError):
                        spread = None
                elif o0.get("details"):
                    details = str(o0["details"]).strip()
                    if details.upper() == "EVEN":
                        spread = 0.0
                    else:
                        parts = details.split()
                        if len(parts) == 2:
                            fav_abbr = normalize_abbr(parts[0])
                            try:
                                val = abs(float(parts[1]))
                                spread = val if fav_abbr == h_abbr else (-val if fav_abbr == a_abbr else None)
                            except ValueError:
                                pass

            status_type = comp.get("status", {}).get("type", {})
            state_raw = status_type.get("state", "pre")
            status_label = "Preview" if state_raw == "pre" else ("Live" if state_raw == "in" else "Final")
            season_type = ev.get("season", {}).get("type", 2)  # 2=Regular, 3=Postseason

            games.append({
                "espn_id": str(ev["id"]),
                "date": d_str,
                "tip_utc": ev.get("date", ""),
                "home_abbr": h_abbr,
                "away_abbr": a_abbr,
                "home_name": home_c["team"].get("displayName", h_abbr),
                "away_name": away_c["team"].get("displayName", a_abbr),
                "home_score": int(home_c["score"]) if str(home_c.get("score", "")).isdigit() else None,
                "away_score": int(away_c["score"]) if str(away_c.get("score", "")).isdigit() else None,
                "spread": spread,
                "status": status_label,
                "status_detail": status_type.get("shortDetail", ""),
                "is_playoffs": 1 if season_type == 3 else 0,
                "neutral": int(bool(comp.get("neutralSite", False))),
            })
        return games

    def fetch_espn_injuries(self) -> dict[str, dict[str, str]]:
        """Return {team_abbr: {normalized_player_name: status_lower}} from ESPN."""
        url = f"{ESPN_NBA_BASE}/injuries"
        resp = self.session.get(url, timeout=15)
        resp.raise_for_status()
        data = resp.json()

        # Map team display names to NBA tricodes via teams endpoint if needed
        teams_resp = self.session.get(f"{ESPN_NBA_BASE}/teams?limit=40", timeout=15).json()
        name_to_abbr = {}
        for t_wrap in teams_resp.get("sports", [{}])[0].get("leagues", [{}])[0].get("teams", []):
            t = t_wrap.get("team", {})
            name_to_abbr[t.get("displayName", "").lower()] = normalize_abbr(t.get("abbreviation", ""))

        inj_map: dict[str, dict[str, str]] = defaultdict(dict)
        for team_block in data.get("injuries", []):
            t_name = str(team_block.get("displayName", "")).lower()
            abbr = name_to_abbr.get(t_name, "")
            if not abbr:
                continue
            for item in team_block.get("injuries", []):
                ath = item.get("athlete", {})
                p_name = normalize_name(ath.get("displayName", ""))
                st = str(item.get("status", "")).lower().strip()
                if p_name:
                    inj_map[abbr][p_name] = st
        return dict(inj_map)

    def fetch_nba_confirmed_starters(self, date_iso: str) -> dict[str, set[str]]:
        """
        Fetch official pre-game confirmed starting 5s (~30 min before tip-off) from NBA.com's
        daily lineups JSON feed (single lightweight request for the entire slate).
        Returns {team_abbr: {normalized_starter_names}} for teams whose lineupStatus == 'Confirmed'.
        """
        try:
            ymd = str(date_iso).replace("-", "")[:8]
            url = f"https://stats.nba.com/js/data/leaders/00_daily_lineups_{ymd}.json"
            resp = self.session.get(url, timeout=12)
            resp.raise_for_status()
            data = resp.json()
            starters: dict[str, set[str]] = {}
            for g in data.get("games", []):
                for side in ("awayTeam", "homeTeam"):
                    tm = g.get(side) or {}
                    abbr = normalize_abbr(tm.get("teamAbbreviation", ""))
                    if not abbr:
                        continue
                    confirmed_names = {
                        normalize_name(p.get("playerName", ""))
                        for p in (tm.get("players") or [])[:5]
                        if str(p.get("lineupStatus", "")).strip().lower() == "confirmed"
                        and p.get("playerName")
                    }
                    if len(confirmed_names) >= 5:
                        starters[abbr] = confirmed_names
            return starters
        except Exception:
            return {}

    def fetch_espn_confirmed_starters(self, espn_event_id: str) -> dict[str, set[str]]:
        """
        Fallback check on ESPN game summary for confirmed starting 5.
        Returns {team_abbr: {normalized_starter_names}} if starters are posted.
        """
        try:
            url = f"{ESPN_NBA_BASE}/summary?event={espn_event_id}"
            resp = self.session.get(url, timeout=12)
            resp.raise_for_status()
            data = resp.json()
            starters: dict[str, set[str]] = {}
            for team_box in data.get("boxscore", {}).get("players", []):
                abbr = normalize_abbr(team_box.get("team", {}).get("abbreviation", ""))
                names = set()
                for stat_grp in team_box.get("statistics", []):
                    for ath_entry in stat_grp.get("athletes", []):
                        if ath_entry.get("starter"):
                            nm = normalize_name(ath_entry.get("athlete", {}).get("displayName", ""))
                            if nm:
                                names.add(nm)
                if len(names) >= 5:
                    starters[abbr] = names
            return starters
        except Exception:
            return {}

    def build_live_features(
        self,
        games: list[dict],
        state: dict,
        inj_map: dict[str, dict[str, str]],
        target_date: str | None = None,
    ) -> pd.DataFrame:
        """Construct the exact live feature matrix matching `build_historical_dataset`."""
        gdate = pd.to_datetime(target_date) if target_date else pd.Timestamp(datetime.now(PACIFIC_TZ).date())
        team_state = state["team_state"]
        player_state = state["player_state"]
        team_roster_hist = state["team_roster_hist"]
        team_dates = state["team_dates"]
        lg_ortg = state["lg_ortg"]
        lg_pace = state["lg_pace"]

        nba_confirmed_all = self.fetch_nba_confirmed_starters(gdate.strftime("%Y-%m-%d"))
        abbr_to_tid = {ts["abbr"]: tid for tid, ts in team_state.items() if ts.get("abbr")}
        cur_season = current_nba_season_end_year(gdate.to_pydatetime())

        # Compute 30-team median live PROJ healthy-roster offset vs season-average box-score lineups
        # (in live PROJ, all ~15 non-injured players have p_play=1.0 vs ~10 active in box scores,
        # which otherwise inflates every healthy team by ~+1.1 off / +0.6 def relative to training).
        _off_gaps, _def_gaps = [], []
        for _tid, _ts in team_state.items():
            if _ts.get("talent_w", 0.0) < 4.0:
                continue
            _allow_prior = _ts.get("gp", 0.0) < 3.0
            _f_entries = []
            for _pid, _pmpg in team_roster_hist.get(_tid, {}).items():
                if _pmpg < 6.0:
                    continue
                _ps = player_state.get(_pid, {})
                if _ps.get("team_id") != _tid:
                    continue
                if not _allow_prior and _ps.get("last_season") != cur_season:
                    continue
                _oi, _di, _u, _rr, _rl = self._get_player_ratings(_ps)
                _f_entries.append({
                    "pid": _pid, "base_min": _pmpg, "p_play": 1.0,
                    "off_imp": _oi, "def_imp": _di, "usg": _u, "reb_rate": _rr, "role": _rl,
                })
            if not _f_entries:
                continue
            _f_alloc = self.project_rotation_minutes(_f_entries, is_playoffs=False)
            _fo, _fd, _, _, _ = self.aggregate_lineup_talent(_f_alloc, season_avg_usg=_ts["avg_usg"])
            _off_gaps.append(_fo - _ts["avg_off_talent"])
            _def_gaps.append(_fd - _ts["avg_def_talent"])
        proj_bias_off = max(0.0, float(np.median(_off_gaps))) if _off_gaps else 0.0
        proj_bias_def = max(0.0, float(np.median(_def_gaps))) if _def_gaps else 0.0

        rows = []

        for g in games:
            h_abbr, a_abbr = g["home_abbr"], g["away_abbr"]
            h_tid, a_tid = abbr_to_tid.get(h_abbr), abbr_to_tid.get(a_abbr)
            if h_tid is None or a_tid is None:
                continue

            h_ts, a_ts = team_state[h_tid], team_state[a_tid]
            is_po = int(g.get("is_playoffs", 0))

            def _rest(tid: int):
                pds = [d for d in team_dates.get(tid, []) if d < gdate]
                if not pds:
                    return 3, 0, 0
                dr = int((gdate - pds[-1]).days)
                b2b = 1 if dr == 1 else 0
                r3 = sum(1 for d in pds[-4:] if 1 <= (gdate - d).days <= 3)
                return min(dr, 5), b2b, (1 if r3 >= 2 else 0)

            h_rest, h_b2b, h_3in4 = _rest(h_tid)
            a_rest, a_b2b, a_3in4 = _rest(a_tid)
            rest_diff = max(-3, min(3, h_rest - a_rest))
            is_neutral = int(g.get("neutral", 0))
            alt_hca = 0.0 if is_neutral else ALTITUDE_BOOST.get(h_abbr, 0.0) * (1.35 if a_b2b else 1.0)

            confirmed = {}
            if g["status"] == "Preview":
                for ab in (h_abbr, a_abbr):
                    if ab in nba_confirmed_all:
                        confirmed[ab] = nba_confirmed_all[ab]
                if (h_abbr not in confirmed) or (a_abbr not in confirmed):
                    espn_conf = self.fetch_espn_confirmed_starters(g["espn_id"])
                    for ab in (h_abbr, a_abbr):
                        if ab not in confirmed and ab in espn_conf:
                            confirmed[ab] = espn_conf[ab]
            both_official = (h_abbr in confirmed) and (a_abbr in confirmed)

            cur_season = current_nba_season_end_year(gdate.to_pydatetime())

            def _eval_live_team(tid: int, abbr: str, ts: dict, b2b_flag: int):
                t_inj = inj_map.get(abbr, {})
                t_starters = confirmed.get(abbr, set())
                entries = []
                notable_out = []
                seen_norms = set()
                allow_prior_season = ts.get("gp", 0.0) < 3.0

                for pid, prior_mpg in team_roster_hist.get(tid, {}).items():
                    if prior_mpg < 6.0:
                        continue
                    ps = player_state.get(pid, {})
                    p_norm = normalize_name(ps.get("name", ""))
                    # Strict current-team & current-season filter (prevents traded/departed ghosts)
                    if ps.get("team_id") != tid and p_norm not in t_starters:
                        continue
                    if not allow_prior_season and ps.get("last_season") != cur_season and p_norm not in t_starters:
                        continue

                    seen_norms.add(p_norm)
                    st = t_inj.get(p_norm, "")

                    if p_norm in t_starters:
                        p_play = 1.0
                    elif st:
                        p_play = INJURY_PLAY_PROB.get(st, 0.50)
                        if b2b_flag and st in ("questionable", "day-to-day") and prior_mpg >= 30.0:
                            p_play = 0.30
                    else:
                        p_play = 1.0

                    if p_play <= 0.50 and prior_mpg >= 18.0:
                        tag = "Out" if p_play == 0.0 else ("Dbt" if p_play <= 0.15 else "Q")
                        notable_out.append(f"{ps.get('name', pid)} ({tag})")

                    off_i, def_i, usg, reb_r, role = self._get_player_ratings(ps)
                    entries.append({
                        "pid": pid,
                        "base_min": prior_mpg,
                        "p_play": p_play,
                        "off_imp": off_i,
                        "def_imp": def_i,
                        "usg": usg,
                        "reb_rate": reb_r,
                        "role": role,
                    })

                # Include any newly-acquired/called-up confirmed starters not yet in team_roster_hist
                for s_norm in t_starters:
                    if s_norm in seen_norms:
                        continue
                    matched_pid, matched_ps = None, None
                    for pid_k, ps_k in player_state.items():
                        if normalize_name(ps_k.get("name", "")) == s_norm:
                            matched_pid, matched_ps = pid_k, ps_k
                            break
                    off_i, def_i, usg, reb_r, role = self._get_player_ratings(matched_ps)
                    entries.append({
                        "pid": matched_pid or -1,
                        "base_min": 26.0,
                        "p_play": 1.0,
                        "off_imp": off_i,
                        "def_imp": def_i,
                        "usg": usg,
                        "reb_rate": reb_r,
                        "role": role,
                    })

                allocated = self.project_rotation_minutes(entries, is_playoffs=bool(is_po))
                o_t, d_t, r_f, u_a, u_gap = self.aggregate_lineup_talent(allocated, season_avg_usg=ts["avg_usg"])

                # Full-strength baseline (same roster with all players active) for pure injury delta
                full_entries = [{**e, "p_play": 1.0} for e in entries]
                full_alloc = self.project_rotation_minutes(full_entries, is_playoffs=bool(is_po))
                full_o_t, full_d_t, _, _, _ = self.aggregate_lineup_talent(full_alloc, season_avg_usg=ts["avg_usg"])

                return o_t, d_t, r_f, u_gap, notable_out[:4], full_o_t, full_d_t

            h_off_tal, h_def_tal, h_reb_foot, h_usg_gap, h_inj_notes, h_full_off, h_full_def = _eval_live_team(h_tid, h_abbr, h_ts, h_b2b)
            a_off_tal, a_def_tal, a_reb_foot, a_usg_gap, a_inj_notes, a_full_off, a_full_def = _eval_live_team(a_tid, a_abbr, a_ts, a_b2b)

            h_dscale = min(1.0, h_ts["talent_w"] / 4.0)
            a_dscale = min(1.0, a_ts["talent_w"] / 4.0)
            h_off_delta = h_dscale * ((h_off_tal - h_ts["avg_off_talent"]) - proj_bias_off)
            h_def_delta = h_dscale * ((h_def_tal - h_ts["avg_def_talent"]) - proj_bias_def)
            a_off_delta = a_dscale * ((a_off_tal - a_ts["avg_off_talent"]) - proj_bias_off)
            a_def_delta = a_dscale * ((a_def_tal - a_ts["avg_def_talent"]) - proj_bias_def)

            h_inj_delta = (h_off_tal - h_full_off) + (h_def_tal - h_full_def)
            a_inj_delta = (a_off_tal - a_full_off) + (a_def_tal - a_full_def)

            net_talent_diff = (h_off_tal + h_def_tal) - (a_off_tal + a_def_tal)
            net_avail_delta_diff = (h_off_delta + h_def_delta) - (a_off_delta + a_def_delta)
            usg_gap_diff = (a_dscale * a_usg_gap) - (h_dscale * h_usg_gap)

            exp_pace = 0.5 * (h_ts["pace"] + a_ts["pace"])
            h_net = h_ts["adj_off"] - h_ts["adj_def"]
            a_net = a_ts["adj_off"] - a_ts["adj_def"]

            efg_diff = (h_ts["off_efg"] + a_ts["def_efg"]) - (a_ts["off_efg"] + h_ts["def_efg"])
            tov_diff = (a_ts["off_tov"] + h_ts["def_tov"]) - (h_ts["off_tov"] + a_ts["def_tov"])
            orb_diff = (h_ts["off_orb"] - a_ts["def_orb"]) - (a_ts["off_orb"] - h_ts["def_orb"])
            ftr_diff = (h_ts["off_ftr"] + a_ts["def_ftr"]) - (a_ts["off_ftr"] + h_ts["def_ftr"])
            tpar_diff = (h_ts["off_3par"] + a_ts["def_3par"]) - (a_ts["off_3par"] + h_ts["def_3par"])

            rows.append({
                **g,
                "both_official": both_official,
                "home_injuries": h_inj_notes,
                "away_injuries": a_inj_notes,
                "home_inj_delta": round(h_inj_delta, 4),
                "away_inj_delta": round(a_inj_delta, 4),
                "home_gp": int(h_ts["gp"]),
                "away_gp": int(a_ts["gp"]),
                "altitude_hca": round(alt_hca, 3),
                "home_b2b": h_b2b,
                "away_b2b": a_b2b,
                "home_3in4": h_3in4,
                "away_3in4": a_3in4,
                "rest_diff": rest_diff,
                "home_off_vs_away_def": round((h_ts["adj_off"] - lg_ortg) + (a_ts["adj_def"] - lg_ortg), 4),
                "away_off_vs_home_def": round((a_ts["adj_off"] - lg_ortg) + (h_ts["adj_def"] - lg_ortg), 4),
                "net_rating_diff": round(h_net - a_net, 4),
                "recent_net_rating_diff": round(h_ts["recent_net"] - a_ts["recent_net"], 4),
                "sos_diff": round(h_ts["sos"] - a_ts["sos"], 4),
                "expected_pace": round(exp_pace - lg_pace, 4),
                "net_talent_diff": round(net_talent_diff, 4),
                "playoff_talent_interaction": round(is_po * net_talent_diff, 4),
                "net_avail_delta_diff": round(net_avail_delta_diff, 4),
                "home_off_delta": round(h_off_delta, 4),
                "home_def_delta": round(h_def_delta, 4),
                "away_off_delta": round(a_off_delta, 4),
                "away_def_delta": round(a_def_delta, 4),
                "usg_gap_diff": round(usg_gap_diff * 100.0, 4),
                "efg_matchup_diff": round(efg_diff * 100.0, 4),
                "tov_matchup_diff": round(tov_diff * 100.0, 4),
                "orb_matchup_diff": round(orb_diff * 100.0, 4),
                "ftr_matchup_diff": round(ftr_diff * 100.0, 4),
                "three_par_matchup_diff": round(tpar_diff * 100.0, 4),
            })

        return pd.DataFrame(rows)

    # ------------------------------------------------------------------
    # 5. Persistent JSON State + Incremental ESPN Boxscore Sync
    #    (100% immune to stats.nba.com Azure/GitHub Actions IP blocks)
    # ------------------------------------------------------------------
    @staticmethod
    def save_state_json(state: dict, path: str) -> None:
        """Persist rolling team/player state to compact JSON keyed by abbr & player_id."""
        serializable = {
            "last_synced_date": state.get("last_synced_date", ""),
            "season_end_year": int(state.get("season_end_year", current_nba_season_end_year())),
            "processed_games": list(state.get("processed_games", []))[-400:],
            "lg_ortg": round(float(state["lg_ortg"]), 4),
            "lg_pace": round(float(state["lg_pace"]), 4),
            "lg_pts_per_tsa": round(float(state.get("lg_pts_per_tsa", 1.15)), 5),
            "lg_efg": round(float(state.get("lg_efg", 0.540)), 5),
            "lg_tov": round(float(state.get("lg_tov", 0.132)), 5),
            "lg_orb": round(float(state.get("lg_orb", 0.240)), 5),
            "lg_ftr": round(float(state.get("lg_ftr", 0.255)), 5),
            "lg_3par": round(float(state.get("lg_3par", 0.400)), 5),
            "team_state": {
                str(tid): {k: (round(v, 5) if isinstance(v, float) else v) for k, v in ts.items()}
                for tid, ts in state["team_state"].items()
            },
            "player_state": {
                str(pid): {k: (round(v, 4) if isinstance(v, float) else v) for k, v in ps.items()}
                for pid, ps in state["player_state"].items()
                if ps.get("eff_poss", 0.0) >= 25.0
            },
            "team_roster_hist": {
                str(tid): {str(pid): round(float(mpg), 3) for pid, mpg in mp.items() if mpg >= 3.0}
                for tid, mp in state["team_roster_hist"].items()
            },
            "team_dates": {
                str(tid): [pd.to_datetime(d).strftime("%Y-%m-%d") for d in dates[-10:]]
                for tid, dates in state["team_dates"].items()
            },
        }
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(serializable, f, separators=(",", ":"))

    @staticmethod
    def load_state_json(path: str) -> dict:
        """Load persisted rolling NBA state from JSON."""
        with open(path, "r", encoding="utf-8") as f:
            raw = json.load(f)
        return {
            "last_synced_date": raw.get("last_synced_date", ""),
            "season_end_year": int(raw.get("season_end_year", current_nba_season_end_year())),
            "processed_games": list(raw.get("processed_games", [])),
            "lg_ortg": float(raw["lg_ortg"]),
            "lg_pace": float(raw["lg_pace"]),
            "lg_pts_per_tsa": float(raw.get("lg_pts_per_tsa", 1.15)),
            "lg_efg": float(raw.get("lg_efg", 0.540)),
            "lg_tov": float(raw.get("lg_tov", 0.132)),
            "lg_orb": float(raw.get("lg_orb", 0.240)),
            "lg_ftr": float(raw.get("lg_ftr", 0.255)),
            "lg_3par": float(raw.get("lg_3par", 0.400)),
            "team_state": {int(tid): ts for tid, ts in raw["team_state"].items()},
            "player_state": {int(pid): ps for pid, ps in raw["player_state"].items()},
            "team_roster_hist": defaultdict(
                dict,
                {int(tid): {int(pid): float(m) for pid, m in mp.items()} for tid, mp in raw["team_roster_hist"].items()},
            ),
            "team_dates": defaultdict(
                list,
                {int(tid): [pd.to_datetime(d) for d in dates] for tid, dates in raw["team_dates"].items()},
            ),
        }

    @staticmethod
    def _parse_espn_pair(val: str) -> tuple[float, float]:
        try:
            a, b = str(val).split("-")
            return float(a), float(b)
        except Exception:
            return 0.0, 0.0

    def sync_state_from_espn(self, state: dict, up_to_date: str) -> int:
        """
        Incrementally ingest all completed NBA games from ESPN public API between
        `state['last_synced_date']` and `up_to_date` (exclusive of in-progress/preview games).
        Zero stats.nba.com calls required. Returns number of newly ingested games.
        """
        last_str = state.get("last_synced_date") or ""
        end_dt = pd.to_datetime(up_to_date)
        start_dt = (pd.to_datetime(last_str) - timedelta(days=1)) if last_str else (end_dt - timedelta(days=3))
        if start_dt > end_dt:
            return 0

        # Check for offseason rollover
        target_season = current_nba_season_end_year(end_dt.to_pydatetime())
        if state.get("season_end_year") and target_season > int(state["season_end_year"]):
            for ts in state["team_state"].values():
                ts["eff_w"] = min(6.0, ts["eff_w"] * 0.35)
                ts["recent_w"] = min(2.0, ts.get("recent_w", 0.0) * 0.25)
                ts["recent_net"] = ts.get("recent_net", 0.0) * 0.35
                ts["adj_off"] = state["lg_ortg"] + 0.55 * (ts["adj_off"] - state["lg_ortg"])
                ts["adj_def"] = state["lg_ortg"] + 0.55 * (ts["adj_def"] - state["lg_ortg"])
                ts["sos"] *= 0.25
                ts["talent_w"] = min(4.0, ts["talent_w"] * 0.30)
                ts["gp"] = 0.0
            for ps in state["player_state"].values():
                for k in ("eff_poss", "off_box_sum", "def_box_sum", "on_off_sum", "usg_num", "reb_foot_sum", "reb_sum", "ast_sum", "blk_sum"):
                    ps[k] *= 0.65
            for mp in state["team_roster_hist"].values():
                for pid in list(mp.keys()):
                    mp[pid] *= 0.85
            state["team_dates"].clear()
            state["season_end_year"] = target_season

        team_state = state["team_state"]
        player_state = state["player_state"]
        team_roster_hist = state["team_roster_hist"]
        team_dates = state["team_dates"]
        processed = set(state.get("processed_games", []))

        abbr_to_tid = {ts["abbr"]: tid for tid, ts in team_state.items() if ts.get("abbr")}
        name_to_pid = {normalize_name(ps.get("name", "")): pid for pid, ps in player_state.items() if ps.get("name")}
        next_synth_pid = max(player_state.keys(), default=9000000) + 1

        ingested = 0
        cur_dt = start_dt
        while cur_dt <= end_dt:
            d_iso = cur_dt.strftime("%Y-%m-%d")
            ymd = cur_dt.strftime("%Y%m%d")
            cur_dt += timedelta(days=1)

            try:
                sb = self.session.get(f"{ESPN_NBA_BASE}/scoreboard?dates={ymd}", timeout=15).json()
            except Exception:
                continue

            for ev in sb.get("events", []):
                comp = (ev.get("competitions") or [{}])[0]
                st_type = comp.get("status", {}).get("type", {})
                if not st_type.get("completed", False):
                    continue
                comps = comp.get("competitors", [])
                hc = next((c for c in comps if c.get("homeAway") == "home"), None)
                ac = next((c for c in comps if c.get("homeAway") == "away"), None)
                if not hc or not ac:
                    continue

                h_abbr = normalize_abbr(hc["team"].get("abbreviation", ""))
                a_abbr = normalize_abbr(ac["team"].get("abbreviation", ""))
                gkey = f"{d_iso}|{h_abbr}|{a_abbr}"
                if gkey in processed:
                    continue

                h_tid, a_tid = abbr_to_tid.get(h_abbr), abbr_to_tid.get(a_abbr)
                if h_tid is None or a_tid is None:
                    continue

                try:
                    sd = self.session.get(f"{ESPN_NBA_BASE}/summary?event={ev['id']}", timeout=15).json()
                except Exception:
                    continue

                bs = sd.get("boxscore", {})
                p_blocks = bs.get("players", [])
                if len(p_blocks) < 2:
                    continue

                # Parse player stats per team from ESPN boxscore
                team_players: dict[str, list[dict]] = {}
                team_totals: dict[str, dict] = {}
                for pb in p_blocks:
                    abbr = normalize_abbr(pb.get("team", {}).get("abbreviation", ""))
                    sgs = pb.get("statistics", [])
                    if not sgs:
                        continue
                    labels = [str(x).upper() for x in sgs[0].get("labels", [])]
                    idx = {lbl: i for i, lbl in enumerate(labels)}
                    recs = []
                    tot = defaultdict(float)
                    for ath in sgs[0].get("athletes", []):
                        vals = ath.get("stats", [])
                        if not vals or ath.get("didNotPlay"):
                            continue
                        try:
                            p_min = float(vals[idx["MIN"]]) if "MIN" in idx else 0.0
                        except (ValueError, IndexError):
                            continue
                        if p_min <= 0.5:
                            continue

                        def _g(k):
                            try:
                                return float(vals[idx[k]]) if k in idx else 0.0
                            except (ValueError, IndexError):
                                return 0.0

                        fgm, fga = self._parse_espn_pair(vals[idx["FG"]]) if "FG" in idx else (0.0, 0.0)
                        fg3m, fg3a = self._parse_espn_pair(vals[idx["3PT"]]) if "3PT" in idx else (0.0, 0.0)
                        ftm, fta = self._parse_espn_pair(vals[idx["FT"]]) if "FT" in idx else (0.0, 0.0)
                        pts = _g("PTS")
                        oreb = _g("OREB")
                        dreb = _g("DREB")
                        ast = _g("AST")
                        stl = _g("STL")
                        blk = _g("BLK")
                        tov = _g("TO")
                        pf = _g("PF")
                        pm = _g("+/-")

                        p_name = ath.get("athlete", {}).get("displayName", "")
                        norm_nm = normalize_name(p_name)
                        pid = name_to_pid.get(norm_nm)
                        if pid is None:
                            pid = next_synth_pid
                            next_synth_pid += 1
                            name_to_pid[norm_nm] = pid

                        recs.append({
                            "PLAYER_ID": pid, "PLAYER_NAME": p_name, "MIN": p_min,
                            "PTS": pts, "FGM": fgm, "FGA": fga, "FG3M": fg3m, "FG3A": fg3a,
                            "FTM": ftm, "FTA": fta, "OREB": oreb, "DREB": dreb,
                            "AST": ast, "STL": stl, "BLK": blk, "TOV": tov, "PF": pf, "PLUS_MINUS": pm,
                        })
                        for k, v in [("MIN", p_min), ("PTS", pts), ("FGM", fgm), ("FGA", fga), ("FG3M", fg3m), ("FG3A", fg3a), ("FTM", ftm), ("FTA", fta), ("OREB", oreb), ("DREB", dreb), ("TOV", tov)]:
                            tot[k] += v
                    team_players[abbr] = recs
                    team_totals[abbr] = tot

                if h_abbr not in team_totals or a_abbr not in team_totals:
                    continue
                ht, at = team_totals[h_abbr], team_totals[a_abbr]
                if ht["FGA"] < 30 or at["FGA"] < 30:
                    continue

                h_ts, a_ts = team_state[h_tid], team_state[a_tid]
                is_po = 1 if ev.get("season", {}).get("type", 2) == 3 else 0

                # Compute pre-game active talent (for avg_off/def_talent tracking)
                def _eval_pre(tid: int, box_recs: list[dict], ts: dict):
                    apids = {int(r["PLAYER_ID"]) for r in box_recs}
                    entries = []
                    for pid in (set(team_roster_hist[tid].keys()) | apids):
                        is_act = pid in apids
                        pmpg = team_roster_hist[tid].get(pid, 10.0 if is_act else 0.0)
                        if not is_act and pmpg < 8.0:
                            continue
                        oi, di, u, rr, rl = self._get_player_ratings(player_state.get(pid))
                        entries.append({"pid": pid, "base_min": max(4.0, pmpg), "p_play": 1.0 if is_act else 0.0, "off_imp": oi, "def_imp": di, "usg": u, "reb_rate": rr, "role": rl})
                    alloc = self.project_rotation_minutes(entries, is_playoffs=bool(is_po))
                    return self.aggregate_lineup_talent(alloc, season_avg_usg=ts["avg_usg"])

                h_off_tal, h_def_tal, h_reb_foot, h_act_usg, _ = _eval_pre(h_tid, team_players[h_abbr], h_ts)
                a_off_tal, a_def_tal, a_reb_foot, a_act_usg, _ = _eval_pre(a_tid, team_players[a_abbr], a_ts)

                poss_h = ht["FGA"] + 0.44 * ht["FTA"] - ht["OREB"] + ht["TOV"]
                poss_a = at["FGA"] + 0.44 * at["FTA"] - at["OREB"] + at["TOV"]
                game_poss = max(60.0, 0.5 * (poss_h + poss_a))
                game_min_h = max(240.0, ht["MIN"])
                pace_48 = game_poss * (240.0 / game_min_h)
                ortg_h = 100.0 * ht["PTS"] / game_poss
                ortg_a = 100.0 * at["PTS"] / game_poss

                efg_h = (ht["FGM"] + 0.5 * ht["FG3M"]) / max(1.0, ht["FGA"])
                efg_a = (at["FGM"] + 0.5 * at["FG3M"]) / max(1.0, at["FGA"])
                tov_h, tov_a = ht["TOV"] / game_poss, at["TOV"] / game_poss
                orb_h = ht["OREB"] / max(1.0, ht["OREB"] + at["DREB"])
                orb_a = at["OREB"] / max(1.0, at["OREB"] + ht["DREB"])
                ftr_h, ftr_a = ht["FTA"] / max(1.0, ht["FGA"]), at["FTA"] / max(1.0, at["FGA"])
                tpar_h, tpar_a = ht["FG3A"] / max(1.0, ht["FGA"]), at["FG3A"] / max(1.0, at["FGA"])

                lg_ortg = state["lg_ortg"]
                h_net_pre = h_ts["adj_off"] - h_ts["adj_def"]
                a_net_pre = a_ts["adj_off"] - a_ts["adj_def"]

                adj_ortg_h = ortg_h - (a_ts["adj_def"] - lg_ortg)
                adj_drtg_h = ortg_a - (a_ts["adj_off"] - lg_ortg)
                adj_ortg_a = ortg_a - (h_ts["adj_def"] - lg_ortg)
                adj_drtg_a = ortg_h - (h_ts["adj_off"] - lg_ortg)

                lg_efg, lg_tov, lg_orb, lg_ftr, lg_3par = state["lg_efg"], state["lg_tov"], state["lg_orb"], state["lg_ftr"], state["lg_3par"]
                adj_oefg_h, adj_defg_h = efg_h - (a_ts["def_efg"] - lg_efg), efg_a - (a_ts["off_efg"] - lg_efg)
                adj_oefg_a, adj_defg_a = efg_a - (h_ts["def_efg"] - lg_efg), efg_h - (h_ts["off_efg"] - lg_efg)
                adj_otov_h, adj_dtov_h = tov_h - (a_ts["def_tov"] - lg_tov), tov_a - (a_ts["off_tov"] - lg_tov)
                adj_otov_a, adj_dtov_a = tov_a - (h_ts["def_tov"] - lg_tov), tov_h - (h_ts["off_tov"] - lg_tov)
                adj_oorb_h, adj_dorb_h = orb_h - (a_ts["def_orb"] - lg_orb), orb_a - (a_ts["off_orb"] - lg_orb)
                adj_oorb_a, adj_dorb_a = orb_a - (h_ts["def_orb"] - lg_orb), orb_h - (h_ts["off_orb"] - lg_orb)
                adj_oftr_h, adj_dftr_h = ftr_h - (a_ts["def_ftr"] - lg_ftr), ftr_a - (a_ts["off_ftr"] - lg_ftr)
                adj_oftr_a, adj_dftr_a = ftr_a - (h_ts["def_ftr"] - lg_ftr), ftr_h - (h_ts["off_ftr"] - lg_ftr)
                adj_o3p_h, adj_d3p_h = tpar_h - (a_ts["def_3par"] - lg_3par), tpar_a - (a_ts["off_3par"] - lg_3par)
                adj_o3p_a, adj_d3p_a = tpar_a - (h_ts["def_3par"] - lg_3par), tpar_h - (h_ts["off_3par"] - lg_3par)

                lg_a = 0.003
                tsa_tot = (ht["FGA"] + 0.44 * ht["FTA"]) + (at["FGA"] + 0.44 * at["FTA"])
                state["lg_pts_per_tsa"] = (1 - lg_a) * state["lg_pts_per_tsa"] + lg_a * ((ht["PTS"] + at["PTS"]) / max(1.0, tsa_tot))
                state["lg_ortg"] = (1 - lg_a) * state["lg_ortg"] + lg_a * (0.5 * (ortg_h + ortg_a))
                state["lg_pace"] = (1 - lg_a) * state["lg_pace"] + lg_a * pace_48
                state["lg_efg"] = (1 - lg_a) * state["lg_efg"] + lg_a * (0.5 * (efg_h + efg_a))
                state["lg_tov"] = (1 - lg_a) * state["lg_tov"] + lg_a * (0.5 * (tov_h + tov_a))
                state["lg_orb"] = (1 - lg_a) * state["lg_orb"] + lg_a * (0.5 * (orb_h + orb_a))
                state["lg_ftr"] = (1 - lg_a) * state["lg_ftr"] + lg_a * (0.5 * (ftr_h + ftr_a))
                state["lg_3par"] = (1 - lg_a) * state["lg_3par"] + lg_a * (0.5 * (tpar_h + tpar_a))

                decay = 0.955
                for ts, adj_o, adj_d, opp_net, o_efg, d_efg, o_tov, d_tov, o_orb, d_orb, o_ftr, d_ftr, o_3p, d_3p, o_tal, d_tal, r_ft, u_act in [
                    (h_ts, adj_ortg_h, adj_drtg_h, a_net_pre, adj_oefg_h, adj_defg_h, adj_otov_h, adj_dtov_h, adj_oorb_h, adj_dorb_h, adj_oftr_h, adj_dftr_h, adj_o3p_h, adj_d3p_h, h_off_tal, h_def_tal, h_reb_foot, h_act_usg),
                    (a_ts, adj_ortg_a, adj_drtg_a, h_net_pre, adj_oefg_a, adj_defg_a, adj_otov_a, adj_dtov_a, adj_oorb_a, adj_dorb_a, adj_oftr_a, adj_dftr_a, adj_o3p_a, adj_d3p_a, a_off_tal, a_def_tal, a_reb_foot, a_act_usg),
                ]:
                    w_new = ts["eff_w"] * decay + 1.0
                    alpha = 1.0 / w_new
                    ts["adj_off"] = (1 - alpha) * ts["adj_off"] + alpha * adj_o
                    ts["adj_def"] = (1 - alpha) * ts["adj_def"] + alpha * adj_d
                    ts["pace"] = (1 - alpha) * ts["pace"] + alpha * pace_48
                    ts["sos"] = (1 - alpha) * ts["sos"] + alpha * opp_net
                    ts["off_efg"] = (1 - alpha) * ts["off_efg"] + alpha * o_efg
                    ts["def_efg"] = (1 - alpha) * ts["def_efg"] + alpha * d_efg
                    ts["off_tov"] = (1 - alpha) * ts["off_tov"] + alpha * o_tov
                    ts["def_tov"] = (1 - alpha) * ts["def_tov"] + alpha * d_tov
                    ts["off_orb"] = (1 - alpha) * ts["off_orb"] + alpha * o_orb
                    ts["def_orb"] = (1 - alpha) * ts["def_orb"] + alpha * d_orb
                    ts["off_ftr"] = (1 - alpha) * ts["off_ftr"] + alpha * o_ftr
                    ts["def_ftr"] = (1 - alpha) * ts["def_ftr"] + alpha * d_ftr
                    ts["off_3par"] = (1 - alpha) * ts["off_3par"] + alpha * o_3p
                    ts["def_3par"] = (1 - alpha) * ts["def_3par"] + alpha * d_3p
                    ts["eff_w"] = w_new
                    ts["gp"] += 1.0

                    rw_new = ts.get("recent_w", 0.0) * 0.85 + 1.0
                    r_alpha = 1.0 / rw_new
                    ts["recent_net"] = (1 - r_alpha) * ts.get("recent_net", 0.0) + r_alpha * (adj_o - adj_d)
                    ts["recent_w"] = rw_new

                    tw_new = ts["talent_w"] * decay + 1.0
                    t_alpha = 1.0 / tw_new
                    ts["avg_off_talent"] = (1 - t_alpha) * ts["avg_off_talent"] + t_alpha * o_tal
                    ts["avg_def_talent"] = (1 - t_alpha) * ts["avg_def_talent"] + t_alpha * d_tal
                    ts["avg_reb_foot"] = (1 - t_alpha) * ts["avg_reb_foot"] + t_alpha * r_ft
                    ts["avg_usg"] = (1 - t_alpha) * ts["avg_usg"] + t_alpha * u_act
                    ts["talent_w"] = tw_new

                gdate_ts = pd.to_datetime(d_iso)
                team_dates[h_tid].append(gdate_ts)
                team_dates[a_tid].append(gdate_ts)

                # Update player Bayesian xImpact
                for tid, box_recs, t_off_m, t_def_m, t_net_g, t_min_tot in [
                    (h_tid, team_players[h_abbr], adj_ortg_h - state["lg_ortg"], state["lg_ortg"] - adj_drtg_h, ortg_h - ortg_a, game_min_h),
                    (a_tid, team_players[a_abbr], adj_ortg_a - state["lg_ortg"], state["lg_ortg"] - adj_drtg_a, ortg_a - ortg_h, max(240.0, at["MIN"])),
                ]:
                    parsed, w_off, w_def, w_min = [], 0.0, 0.0, 0.0
                    for rec in box_recs:
                        p_min = rec["MIN"]
                        p_poss = max(1.0, (p_min / t_min_tot) * 5.0 * game_poss)
                        tsa = rec["FGA"] + 0.44 * rec["FTA"]
                        raw_off = (((rec["PTS"] - 0.91 * state["lg_pts_per_tsa"] * tsa) + 0.15 * rec["FG3M"] + 0.65 * rec["AST"] + 0.45 * rec["OREB"] - 0.90 * rec["TOV"]) / p_poss) * 100.0
                        raw_def = ((1.35 * rec["STL"] + 0.85 * rec["BLK"] + 0.24 * rec["DREB"] - 0.30 * rec["PF"]) / p_poss) * 100.0
                        w_off += p_min * raw_off
                        w_def += p_min * raw_def
                        w_min += p_min
                        parsed.append((rec, p_min, p_poss, raw_off, raw_def))
                    if w_min <= 0:
                        continue
                    off_shift = (t_off_m / 5.0) - (w_off / w_min)
                    def_shift = (t_def_m / 5.0) - (w_def / w_min)
                    for rec, p_min, p_poss, raw_off, raw_def in parsed:
                        pid = rec["PLAYER_ID"]
                        off_b = max(-18.0, min(18.0, raw_off + 0.55 * off_shift))
                        def_b = max(-12.0, min(12.0, raw_def + 0.70 * def_shift))
                        on_off = max(-20.0, min(20.0, (rec["PLUS_MINUS"] / p_poss) * 100.0 - t_net_g))
                        ps = player_state.get(pid)
                        if ps is None:
                            ps = {"name": rec["PLAYER_NAME"], "team_id": tid, "eff_poss": 0.0, "off_box_sum": 0.0, "def_box_sum": 0.0, "on_off_sum": 0.0, "usg_num": 0.0, "reb_foot_sum": 0.0, "reb_sum": 0.0, "ast_sum": 0.0, "blk_sum": 0.0}
                            player_state[pid] = ps
                        p_dec = 0.986
                        prev_tid = ps.get("team_id")
                        ps["name"] = rec["PLAYER_NAME"] or ps["name"]
                        ps["team_id"] = tid
                        ps["last_season"] = target_season
                        ps["eff_poss"] = ps["eff_poss"] * p_dec + p_poss
                        ps["off_box_sum"] = ps["off_box_sum"] * p_dec + off_b * p_poss
                        ps["def_box_sum"] = ps["def_box_sum"] * p_dec + def_b * p_poss
                        ps["on_off_sum"] = ps["on_off_sum"] * p_dec + on_off * p_poss
                        ps["usg_num"] = ps["usg_num"] * p_dec + (rec["FGA"] + 0.44 * rec["FTA"] + rec["TOV"])
                        ps["reb_foot_sum"] = ps["reb_foot_sum"] * p_dec + (rec["OREB"] + 0.70 * rec["DREB"])
                        ps["reb_sum"] = ps["reb_sum"] * p_dec + (rec["OREB"] + rec["DREB"])
                        ps["ast_sum"] = ps["ast_sum"] * p_dec + rec["AST"]
                        ps["blk_sum"] = ps["blk_sum"] * p_dec + rec["BLK"]
                        if prev_tid is not None and prev_tid != tid:
                            team_roster_hist[prev_tid].pop(pid, None)
                        for other_tid, mp in team_roster_hist.items():
                            if other_tid != tid and pid in mp:
                                mp.pop(pid, None)
                        old_m = team_roster_hist[tid].get(pid)
                        team_roster_hist[tid][pid] = p_min if old_m is None else (0.84 * old_m + 0.16 * p_min)

                processed.add(gkey)
                state["last_synced_date"] = max(state.get("last_synced_date", ""), d_iso)
                ingested += 1

        state["processed_games"] = sorted(processed)[-400:]
        return ingested

