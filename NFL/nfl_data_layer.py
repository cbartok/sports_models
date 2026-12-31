"""
NFL V2 Data Layer — 100% Point-in-Time (Zero End-of-Season Leakage) + Starting-QB EPA.

Data sources (all free, zero API keys):
  - nflverse games.csv (2009-present): schedules, scores, neutral flags, exact rest days,
    Vegas closing spreads, and real-time / historical starting QBs (home_qb_id, away_qb_id).
  - nflverse stats_team_week_{year}.csv: weekly team Off/Def Pass & Rush EPA/play,
    aggregated strictly BEFORE Week k and blended with a decaying prior-season prior.
  - nflverse stats_player_week_{year}.csv: weekly QB passing+rushing EPA/play,
    decayed across seasons (0.70/yr) and regressed toward backup/rookie prior (-0.12 EPA/play, 120 plays).
  - ESPN NFL Public JSON API: live DraftKings spreads for upcoming 7-day slate.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
import re

import numpy as np
import pandas as pd
import requests

QB_PRIOR_EPA = -0.12
QB_PRIOR_PLAYS = 120.0
QB_SWAP_EPA_WEIGHT = 0.75
NFL_PASS_PLAY_SHARE = 0.58

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    )
}

ESPN_NFL_BASE_URL = "https://site.api.espn.com/apis/site/v2/sports/football/nfl"
NFLVERSE_GAMES_URL = "https://raw.githubusercontent.com/nflverse/nfldata/master/data/games.csv"
NFLVERSE_TEAM_WEEK_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/stats_team/"
    "stats_team_week_{year}.csv"
)
NFLVERSE_PLAYER_WEEK_URL = (
    "https://github.com/nflverse/nflverse-data/releases/download/stats_player/"
    "stats_player_week_{year}.csv"
)

RELOC_ABBR = {
    "STL": "LA",
    "LAR": "LA",
    "SD": "LAC",
    "OAK": "LV",
    "WSH": "WAS",
    "JAC": "JAX",
}

ABBR_TO_CANONICAL = {
    "ARI": "Arizona",
    "ATL": "Atlanta",
    "BAL": "Baltimore",
    "BUF": "Buffalo",
    "CAR": "Carolina",
    "CHI": "Chicago",
    "CIN": "Cincinnati",
    "CLE": "Cleveland",
    "DAL": "Dallas",
    "DEN": "Denver",
    "DET": "Detroit",
    "GB": "Green Bay",
    "HOU": "Houston",
    "IND": "Indianapolis",
    "JAX": "Jacksonville",
    "KC": "Kansas City",
    "LA": "LA Rams",
    "LAC": "LA Chargers",
    "LV": "Las Vegas",
    "MIA": "Miami",
    "MIN": "Minnesota",
    "NE": "New England",
    "NO": "New Orleans",
    "NYG": "NY Giants",
    "NYJ": "NY Jets",
    "PHI": "Philadelphia",
    "PIT": "Pittsburgh",
    "SEA": "Seattle",
    "SF": "San Francisco",
    "TB": "Tampa Bay",
    "TEN": "Tennessee",
    "WAS": "Washington",
}


def _nfl_season_for_date(dt):
    dt = pd.to_datetime(dt)
    return dt.year - 1 if dt.month <= 2 else dt.year


def _format_short_date(dt):
    dt = pd.to_datetime(dt)
    return f"{dt.strftime('%b')} {dt.day}"


class NflDataLayer:
    def __init__(self, max_workers=10):
        self.max_workers = max_workers
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        self._games_cache = None

    def normalize_abbr(self, series):
        return series.astype(str).str.strip().str.upper().replace(RELOC_ABBR)

    def normalize_team_name(self, series):
        return self.normalize_abbr(series).replace(ABBR_TO_CANONICAL)

    def _load_nflverse_games(self):
        if self._games_cache is None:
            df = pd.read_csv(NFLVERSE_GAMES_URL)
            df["home_abbr"] = self.normalize_abbr(df["home_team"])
            df["away_abbr"] = self.normalize_abbr(df["away_team"])
            self._games_cache = df
        return self._games_cache.copy()

    def _fetch_team_week(self, year):
        url = NFLVERSE_TEAM_WEEK_URL.format(year=year)
        cols = [
            "season", "week", "team", "opponent_team",
            "passing_epa", "rushing_epa", "attempts", "sacks_suffered", "carries",
        ]
        try:
            df = pd.read_csv(url, usecols=cols)
        except Exception:
            return pd.DataFrame(columns=cols)
        df["team"] = self.normalize_abbr(df["team"])
        df["opponent_team"] = self.normalize_abbr(df["opponent_team"])
        return df

    def _fetch_qb_week(self, year):
        url = NFLVERSE_PLAYER_WEEK_URL.format(year=year)
        cols = [
            "season", "week", "player_id", "player_display_name", "position",
            "passing_epa", "rushing_epa", "attempts", "sacks_suffered", "carries",
        ]
        try:
            df = pd.read_csv(url, usecols=cols)
        except Exception:
            return pd.DataFrame(columns=cols)
        return df[df["position"] == "QB"].copy()

    def _build_point_in_time_tables(self, years):
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            team_wks = pd.concat(list(pool.map(self._fetch_team_week, years)), ignore_index=True)
            qb_wks = pd.concat(list(pool.map(self._fetch_qb_week, years)), ignore_index=True)

        team_wks["pass_plays"] = team_wks["attempts"].fillna(0) + team_wks["sacks_suffered"].fillna(0)
        team_wks["rush_plays"] = team_wks["carries"].fillna(0)
        team_wks["tot_plays"] = team_wks["pass_plays"] + team_wks["rush_plays"]
        team_wks["pass_epa"] = team_wks["passing_epa"].fillna(0)
        team_wks["rush_epa"] = team_wks["rushing_epa"].fillna(0)
        team_wks["tot_epa"] = team_wks["pass_epa"] + team_wks["rush_epa"]

        agg_cols = ["tot_epa", "pass_epa", "rush_epa", "tot_plays", "pass_plays", "rush_plays"]
        off_yr = team_wks.groupby(["season", "team"], as_index=False)[agg_cols].sum()
        def_yr = (
            team_wks.groupby(["season", "opponent_team"], as_index=False)[agg_cols]
            .sum()
            .rename(columns={"opponent_team": "team"})
        )

        prev_off, prev_def = {}, {}
        for _, r in off_yr.iterrows():
            prev_off[(int(r["season"]) + 1, r["team"])] = (
                r["tot_epa"] / max(1, r["tot_plays"]),
                r["pass_epa"] / max(1, r["pass_plays"]),
                r["rush_epa"] / max(1, r["rush_plays"]),
            )
        for _, r in def_yr.iterrows():
            prev_def[(int(r["season"]) + 1, r["team"])] = (
                r["tot_epa"] / max(1, r["tot_plays"]),
                r["pass_epa"] / max(1, r["pass_plays"]),
                r["rush_epa"] / max(1, r["rush_plays"]),
            )

        team_wks = team_wks.sort_values(["season", "team", "week"])
        off_cum, def_cum = {}, {}

        all_teams = sorted(ABBR_TO_CANONICAL.keys())
        for yr in years:
            for tm in all_teams:
                p_tot, p_pass, p_rush = prev_off.get((yr, tm), (0.0, 0.0, 0.0))
                grp = team_wks[(team_wks["season"] == yr) & (team_wks["team"] == tm)]
                c_te = c_pe = c_re = c_tp = c_pp = c_rp = 0.0
                for wk in range(1, 24):
                    off_cum[(yr, wk, tm)] = (
                        (c_te + 350.0 * 0.6 * p_tot) / (c_tp + 350.0),
                        (c_pe + 220.0 * 0.6 * p_pass) / (c_pp + 220.0),
                        (c_re + 150.0 * 0.6 * p_rush) / (c_rp + 150.0),
                    )
                    wrow = grp[grp["week"] == wk]
                    if not wrow.empty:
                        c_te += float(wrow["tot_epa"].sum())
                        c_pe += float(wrow["pass_epa"].sum())
                        c_re += float(wrow["rush_epa"].sum())
                        c_tp += float(wrow["tot_plays"].sum())
                        c_pp += float(wrow["pass_plays"].sum())
                        c_rp += float(wrow["rush_plays"].sum())

                p_tot, p_pass, p_rush = prev_def.get((yr, tm), (0.0, 0.0, 0.0))
                grp_d = team_wks[(team_wks["season"] == yr) & (team_wks["opponent_team"] == tm)]
                c_te = c_pe = c_re = c_tp = c_pp = c_rp = 0.0
                for wk in range(1, 24):
                    def_cum[(yr, wk, tm)] = (
                        (c_te + 350.0 * 0.6 * p_tot) / (c_tp + 350.0),
                        (c_pe + 220.0 * 0.6 * p_pass) / (c_pp + 220.0),
                        (c_re + 150.0 * 0.6 * p_rush) / (c_rp + 150.0),
                    )
                    wrow = grp_d[grp_d["week"] == wk]
                    if not wrow.empty:
                        c_te += float(wrow["tot_epa"].sum())
                        c_pe += float(wrow["pass_epa"].sum())
                        c_re += float(wrow["rush_epa"].sum())
                        c_tp += float(wrow["tot_plays"].sum())
                        c_pp += float(wrow["pass_plays"].sum())
                        c_rp += float(wrow["rush_plays"].sum())

        qb_wks["qb_plays"] = (
            qb_wks["attempts"].fillna(0) + qb_wks["sacks_suffered"].fillna(0) + qb_wks["carries"].fillna(0)
        )
        qb_wks["qb_epa"] = qb_wks["passing_epa"].fillna(0) + qb_wks["rushing_epa"].fillna(0)
        qb_wks = qb_wks.sort_values(["player_id", "season", "week"])

        qb_lookup, qb_latest = {}, {}
        qb_latest_by_name = {}
        for pid, grp in qb_wks.groupby("player_id"):
            dec_epa, dec_plays, last_yr = 0.0, 0.0, None
            disp_name = ""
            for _, r in grp.iterrows():
                yr, wk = int(r["season"]), int(r["week"])
                if pd.notna(r.get("player_display_name")):
                    disp_name = str(r["player_display_name"]).strip()
                if last_yr is not None and yr > last_yr:
                    decay = 0.70 ** (yr - last_yr)
                    dec_epa *= decay
                    dec_plays *= decay
                qb_lookup[(pid, yr, wk)] = (dec_epa + QB_PRIOR_PLAYS * QB_PRIOR_EPA) / (dec_plays + QB_PRIOR_PLAYS)
                dec_epa += float(r["qb_epa"])
                dec_plays += float(r["qb_plays"])
                last_yr = yr
            latest_val = (dec_epa + QB_PRIOR_PLAYS * QB_PRIOR_EPA) / (dec_plays + QB_PRIOR_PLAYS)
            qb_latest[pid] = latest_val
            if disp_name:
                nkey = "".join(ch for ch in disp_name.lower() if ch.isalnum())
                qb_latest_by_name[nkey] = latest_val

        self._qb_latest_by_name = qb_latest_by_name
        return off_cum, def_cum, qb_lookup, qb_latest

    def _fetch_espn_scoreboard_day(self, day_dt):
        date_str = pd.to_datetime(day_dt).strftime("%Y%m%d")
        resp = self.session.get(
            f"{ESPN_NFL_BASE_URL}/scoreboard",
            params={"dates": date_str},
            timeout=15,
        )
        resp.raise_for_status()
        games = []
        for ev in resp.json().get("events", []):
            comp = ev["competitions"][0]
            competitors = {c["homeAway"]: c for c in comp.get("competitors", [])}
            if "home" not in competitors or "away" not in competitors:
                continue
            home, away = competitors["home"], competitors["away"]
            game_dt = pd.to_datetime(ev["date"], utc=True).tz_convert("US/Eastern")
            completed = comp.get("status", {}).get("type", {}).get("completed", False)

            spread = np.nan
            odds_list = comp.get("odds") or []
            if odds_list and odds_list[0].get("spread") is not None:
                try:
                    spread = -float(odds_list[0]["spread"])
                except (TypeError, ValueError):
                    spread = np.nan

            games.append(
                {
                    "game_id": str(ev["id"]),
                    "date": _format_short_date(game_dt),
                    "start_time_utc": str(ev.get("date") or ""),
                    "start_time_pt": game_dt.tz_convert("America/Los_Angeles").strftime("%-I:%M %p PT"),
                    "completed": completed,
                    "neutral": int(bool(comp.get("neutralSite", False))),
                    "away_abbr": away["team"].get("abbreviation", "").upper(),
                    "home_abbr": home["team"].get("abbreviation", "").upper(),
                    "away_espn_id": str(away["team"].get("id", "")),
                    "home_espn_id": str(home["team"].get("id", "")),
                    "espn_spread": spread,
                }
            )
        return games

    def _fetch_espn_qb_statuses(self):
        """Return {canonical_team_name: {lowercased QB name/last_name: status}} for Out/Doubtful/Questionable QBs."""
        prio = {"Out": 3, "Doubtful": 2, "Questionable": 1}
        try:
            data = self.session.get(f"{ESPN_NFL_BASE_URL}/injuries", timeout=15).json()
            out = {}
            for grp in data.get("injuries", []):
                tname = grp.get("displayName", "").lower()
                qbs = {}
                for inj in grp.get("injuries", []):
                    st = str(inj.get("status", ""))
                    if st not in prio:
                        continue
                    ath = inj.get("athlete", {})
                    if ath.get("position", {}).get("abbreviation") == "QB":
                        full = str(ath.get("displayName", "")).strip().lower()
                        if full:
                            for key in (full, full.split()[-1]):
                                prev = qbs.get(key)
                                if prev is None or prio[st] > prio[prev]:
                                    qbs[key] = st
                if qbs:
                    out[tname] = qbs
            return out
        except Exception:
            return {}

    def _fetch_espn_out_qbs(self):
        """Return {canonical_team_name: set of lowercased Out/Doubtful QB names} from ESPN."""
        statuses = self._fetch_espn_qb_statuses()
        return {
            tname: {k for k, st in qbs.items() if st in ("Out", "Doubtful")}
            for tname, qbs in statuses.items()
            if any(st in ("Out", "Doubtful") for st in qbs.values())
        }

    @staticmethod
    def _get_qb_status(canonical_team, qb_name, espn_qb_statuses):
        if not qb_name or not espn_qb_statuses:
            return ""
        c_low = str(canonical_team).lower().replace("la ", "los angeles ").replace("ny ", "new york ").strip()
        q_low = str(qb_name).strip().lower()
        q_last = q_low.split()[-1] if q_low else ""
        for k, qbs in espn_qb_statuses.items():
            if k.startswith(c_low):
                return qbs.get(q_low) or qbs.get(q_last) or ""
        return ""

    @staticmethod
    def _is_qb_out(canonical_team, qb_name, espn_out_qbs):
        if not qb_name or not espn_out_qbs:
            return False
        c_low = str(canonical_team).lower().replace("la ", "los angeles ").replace("ny ", "new york ").strip()
        q_low = str(qb_name).strip().lower()
        q_last = q_low.split()[-1] if q_low else ""
        for k, qbs in espn_out_qbs.items():
            if k.startswith(c_low):
                return (q_low in qbs) or (q_last in qbs)
        return False

    def _fetch_espn_qb_depth_chart(self, team_espn_id):
        """Return ordered list of QB display names from ESPN's live depth chart (cached per team)."""
        if not team_espn_id:
            return []
        cache = getattr(self, "_espn_qb_dc_cache", None)
        if cache is None:
            cache = {}
            self._espn_qb_dc_cache = cache
        tid = str(team_espn_id)
        if tid in cache:
            return cache[tid]
        qbs = []
        try:
            url = f"{ESPN_NFL_BASE_URL}/teams/{tid}/depthcharts"
            data = self.session.get(url, timeout=10).json()
            for item in data.get("items", []) or data.get("depthchart", []):
                pos_map = item.get("positions", {})
                if "qb" not in pos_map:
                    continue
                for ath in pos_map["qb"].get("athletes", []):
                    bname = str(ath.get("displayName") or "").strip()
                    if bname and bname not in qbs:
                        qbs.append(bname)
                if qbs:
                    break
        except Exception:
            pass
        cache[tid] = qbs
        return qbs

    def _fetch_espn_backup_qb(self, team_espn_id, canonical_team, starter_qb_name, espn_qb_statuses):
        """Return (backup_display_name, backup_shrunk_epa) from ESPN's live depth chart (falls back to QB_PRIOR_EPA)."""
        if not team_espn_id:
            return "", QB_PRIOR_EPA
        starter_norm = "".join(ch for ch in str(starter_qb_name).lower() if ch.isalnum())
        starter_last = str(starter_qb_name).strip().lower().split()[-1] if starter_qb_name else ""
        qb_by_name = getattr(self, "_qb_latest_by_name", {})
        for bname in self._fetch_espn_qb_depth_chart(team_espn_id):
            bnorm = "".join(ch for ch in bname.lower() if ch.isalnum())
            blast = bname.lower().split()[-1]
            if bnorm == starter_norm or (starter_last and blast == starter_last):
                continue
            bst = self._get_qb_status(canonical_team, bname, espn_qb_statuses)
            if bst in ("Out", "Doubtful"):
                continue
            return bname, float(qb_by_name.get(bnorm, QB_PRIOR_EPA))
        return "", QB_PRIOR_EPA

    def create_dataframe(self, start_day, end_day, include_completed=False):
        start_dt = pd.to_datetime(start_day).normalize()
        end_dt = pd.to_datetime(end_day).normalize()
        days = pd.date_range(start_dt, end_dt, freq="D")

        all_games = []
        with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
            for f in as_completed([pool.submit(self._fetch_espn_scoreboard_day, d) for d in days]):
                all_games.extend(f.result())

        if not all_games:
            return pd.DataFrame()

        df = pd.DataFrame(all_games).drop_duplicates("game_id")
        if not include_completed:
            df = df[~df["completed"]].copy()
        if df.empty:
            return df

        df["away_abbr"] = self.normalize_abbr(df["away_abbr"])
        df["home_abbr"] = self.normalize_abbr(df["home_abbr"])
        df["away_name"] = df["away_abbr"].replace(ABBR_TO_CANONICAL)
        df["home_name"] = df["home_abbr"].replace(ABBR_TO_CANONICAL)

        season = _nfl_season_for_date(start_dt)
        nv = self._load_nflverse_games()
        nv_s = nv[nv["season"] == season].copy()
        nv_s["date"] = pd.to_datetime(nv_s["gameday"]).apply(_format_short_date)

        latest_qb = {}
        for _, r in nv_s.sort_values("week").iterrows():
            if pd.notna(r.get("home_qb_id")):
                latest_qb[r["home_abbr"]] = (r["home_qb_id"], r.get("home_qb_name", ""))
            if pd.notna(r.get("away_qb_id")):
                latest_qb[r["away_abbr"]] = (r["away_qb_id"], r.get("away_qb_name", ""))

        df = df.merge(
            nv_s[
                [
                    "date", "week", "away_abbr", "home_abbr",
                    "away_rest", "home_rest", "spread_line",
                    "away_qb_id", "away_qb_name", "home_qb_id", "home_qb_name",
                ]
            ].drop_duplicates(["date", "away_abbr", "home_abbr"]),
            on=["date", "away_abbr", "home_abbr"],
            how="left",
        )

        years = list(range(max(2009, season - 3), season + 1))
        off_cum, def_cum, qb_lookup, qb_latest = self._build_point_in_time_tables(years)
        espn_qb_statuses = self._fetch_espn_qb_statuses()

        # Build each team's completed-game starting-QB EPA history for this season (for qb_delta_diff)
        completed_s = nv_s[nv_s["home_score"].notna() & nv_s["away_score"].notna()].sort_values("week")
        season_qb_hist = {}
        for _, r in completed_s.iterrows():
            rwk = int(r["week"])
            h_q = qb_lookup.get((r.get("home_qb_id"), season, rwk), QB_PRIOR_EPA)
            a_q = qb_lookup.get((r.get("away_qb_id"), season, rwk), QB_PRIOR_EPA)
            season_qb_hist.setdefault(r["home_abbr"], []).append((rwk, h_q))
            season_qb_hist.setdefault(r["away_abbr"], []).append((rwk, a_q))

        rows = []
        for _, g in df.iterrows():
            wk = int(g["week"]) if pd.notna(g["week"]) else 1
            ht, at = g["home_abbr"], g["away_abbr"]
            ho = off_cum.get((season, wk, ht), (0.0, 0.0, 0.0))
            ao = off_cum.get((season, wk, at), (0.0, 0.0, 0.0))
            hd = def_cum.get((season, wk, ht), (0.0, 0.0, 0.0))
            ad = def_cum.get((season, wk, at), (0.0, 0.0, 0.0))

            hqb_id = g["home_qb_id"] if pd.notna(g.get("home_qb_id")) else latest_qb.get(ht, (None, ""))[0]
            aqb_id = g["away_qb_id"] if pd.notna(g.get("away_qb_id")) else latest_qb.get(at, (None, ""))[0]
            hqb_name = g["home_qb_name"] if pd.notna(g.get("home_qb_name")) else latest_qb.get(ht, (None, ""))[1]
            aqb_name = g["away_qb_name"] if pd.notna(g.get("away_qb_name")) else latest_qb.get(at, (None, ""))[1]

            hqb = qb_lookup.get((hqb_id, season, wk), qb_latest.get(hqb_id, QB_PRIOR_EPA))
            aqb = qb_lookup.get((aqb_id, season, wk), qb_latest.get(aqb_id, QB_PRIOR_EPA))

            # For upcoming games, prefer ESPN's live depth chart QB1 to catch healthy coach benchings
            # (e.g., Will Howard -> Drew Allar) and starters returning from injury.
            if not bool(g.get("completed", False)):
                qb_by_name = getattr(self, "_qb_latest_by_name", {})
                for side_is_home in (True, False):
                    tid = g.get("home_espn_id", "") if side_is_home else g.get("away_espn_id", "")
                    tname = g["home_name"] if side_is_home else g["away_name"]
                    cur_name = hqb_name if side_is_home else aqb_name
                    dc_qbs = self._fetch_espn_qb_depth_chart(tid)
                    if not dc_qbs:
                        continue
                    dc_qb1 = dc_qbs[0]
                    def _strip_suf(s):
                        return re.sub(r"\b(jr|sr|ii|iii|iv)\b\.?", "", str(s or "").lower()).strip()
                    dc_clean = _strip_suf(dc_qb1)
                    cur_clean = _strip_suf(cur_name)
                    dc_norm = "".join(ch for ch in dc_clean if ch.isalnum())
                    cur_norm = "".join(ch for ch in cur_clean if ch.isalnum())
                    dc_last = dc_clean.split()[-1] if dc_clean else ""
                    cur_last = cur_clean.split()[-1] if cur_clean else ""
                    if dc_norm != cur_norm and (not cur_last or dc_last != cur_last):
                        new_epa = float(qb_by_name.get(dc_norm, qb_by_name.get("".join(ch for ch in dc_qb1.lower() if ch.isalnum()), QB_PRIOR_EPA)))
                        print(f"  [QB Depth Chart] {tname}: {cur_name} -> {dc_qb1} (EPA={new_epa:+.4f})")
                        if side_is_home:
                            hqb_name, hqb = dc_qb1, new_epa
                        else:
                            aqb_name, aqb = dc_qb1, new_epa

            h_qb_status = self._get_qb_status(g["home_name"], hqb_name, espn_qb_statuses)
            a_qb_status = self._get_qb_status(g["away_name"], aqb_name, espn_qb_statuses)
            h_starter_out = h_qb_status in ("Out", "Doubtful")
            a_starter_out = a_qb_status in ("Out", "Doubtful")
            h_starter_q = h_qb_status == "Questionable"
            a_starter_q = a_qb_status == "Questionable"
            if h_starter_out or h_starter_q:
                h_bname, h_bepa = self._fetch_espn_backup_qb(
                    g.get("home_espn_id", ""), g["home_name"], hqb_name, espn_qb_statuses
                )
                if h_starter_out:
                    hqb = h_bepa
                    hqb_name = f"{h_bname or 'Backup'} ({hqb_name.split()[-1]} Out)"
                else:
                    hqb = 0.5 * hqb + 0.5 * h_bepa
                    hqb_name = f"{hqb_name} / {h_bname} (50/50)" if h_bname else f"{hqb_name} (Q · 50/50)"
            if a_starter_out or a_starter_q:
                a_bname, a_bepa = self._fetch_espn_backup_qb(
                    g.get("away_espn_id", ""), g["away_name"], aqb_name, espn_qb_statuses
                )
                if a_starter_out:
                    aqb = a_bepa
                    aqb_name = f"{a_bname or 'Backup'} ({aqb_name.split()[-1]} Out)"
                else:
                    aqb = 0.5 * aqb + 0.5 * a_bepa
                    aqb_name = f"{aqb_name} / {a_bname} (50/50)" if a_bname else f"{aqb_name} (Q · 50/50)"

            h_prior_qbs = [q for rwk, q in season_qb_hist.get(ht, []) if rwk < wk]
            a_prior_qbs = [q for rwk, q in season_qb_hist.get(at, []) if rwk < wk]
            h_qb_delta = (hqb - float(np.mean(h_prior_qbs))) if h_prior_qbs else 0.0
            a_qb_delta = (aqb - float(np.mean(a_prior_qbs))) if a_prior_qbs else 0.0

            ho_tot = ho[0] + NFL_PASS_PLAY_SHARE * QB_SWAP_EPA_WEIGHT * h_qb_delta
            ao_tot = ao[0] + NFL_PASS_PLAY_SHARE * QB_SWAP_EPA_WEIGHT * a_qb_delta
            ho_pass = ho[1] + QB_SWAP_EPA_WEIGHT * h_qb_delta
            ao_pass = ao[1] + QB_SWAP_EPA_WEIGHT * a_qb_delta

            spread = g["espn_spread"] if pd.notna(g["espn_spread"]) else g["spread_line"]

            rows.append(
                {
                    "away_name": g["away_name"],
                    "home_name": g["home_name"],
                    "away_qb": aqb_name,
                    "home_qb": hqb_name,
                    "starter_qb_out": bool(h_starter_out or a_starter_out),
                    "starter_qb_questionable": bool(h_starter_q or a_starter_q),
                    "date": g["date"],
                    "start_time_utc": str(g.get("start_time_utc") or ""),
                    "start_time_pt": str(g.get("start_time_pt") or ""),
                    "neutral": int(g["neutral"]),
                    "away_short_rest": int(g["away_rest"] < 6) if pd.notna(g["away_rest"]) else 0,
                    "away_long_rest": int(g["away_rest"] > 10) if pd.notna(g["away_rest"]) else 0,
                    "home_short_rest": int(g["home_rest"] < 6) if pd.notna(g["home_rest"]) else 0,
                    "home_long_rest": int(g["home_rest"] > 10) if pd.notna(g["home_rest"]) else 0,
                    "spread": spread,
                    "net_epa": (ho_tot - hd[0]) - (ao_tot - ad[0]),
                    "home_off_epa_matchup": ho_tot + ad[0],
                    "away_off_epa_matchup": -ao_tot - hd[0],
                    "home_pass_epa_matchup": ho_pass + ad[1],
                    "away_pass_epa_matchup": -ao_pass - hd[1],
                    "home_rush_epa_matchup": ho[2] + ad[2],
                    "away_rush_epa_matchup": -ao[2] - hd[2],
                    "qb_epa_diff": hqb - aqb,
                }
            )
        return pd.DataFrame(rows)

    def create_historical_dataframe(self, first_year=2010, last_year=2025):
        nv = self._load_nflverse_games()
        g_df = nv[
            (nv["season"] >= first_year)
            & (nv["season"] <= last_year)
            & nv["home_score"].notna()
            & nv["away_score"].notna()
        ].sort_values(["season", "week"]).reset_index(drop=True)

        years = list(range(first_year - 1, last_year + 1))
        off_cum, def_cum, qb_lookup, _ = self._build_point_in_time_tables(years)

        team_qb_hist = {}
        rows = []
        for _, g in g_df.iterrows():
            yr, wk = int(g["season"]), int(g["week"])
            ht, at = g["home_abbr"], g["away_abbr"]
            ho = off_cum.get((yr, wk, ht), (0.0, 0.0, 0.0))
            ao = off_cum.get((yr, wk, at), (0.0, 0.0, 0.0))
            hd = def_cum.get((yr, wk, ht), (0.0, 0.0, 0.0))
            ad = def_cum.get((yr, wk, at), (0.0, 0.0, 0.0))

            hqb = qb_lookup.get((g.get("home_qb_id"), yr, wk), QB_PRIOR_EPA)
            aqb = qb_lookup.get((g.get("away_qb_id"), yr, wk), QB_PRIOR_EPA)

            h_hist = team_qb_hist.get((yr, ht), [])
            a_hist = team_qb_hist.get((yr, at), [])
            h_qb_delta = (hqb - float(np.mean(h_hist))) if h_hist else 0.0
            a_qb_delta = (aqb - float(np.mean(a_hist))) if a_hist else 0.0

            ho_tot = ho[0] + NFL_PASS_PLAY_SHARE * QB_SWAP_EPA_WEIGHT * h_qb_delta
            ao_tot = ao[0] + NFL_PASS_PLAY_SHARE * QB_SWAP_EPA_WEIGHT * a_qb_delta
            ho_pass = ho[1] + QB_SWAP_EPA_WEIGHT * h_qb_delta
            ao_pass = ao[1] + QB_SWAP_EPA_WEIGHT * a_qb_delta

            rows.append(
                {
                    "away_name": ABBR_TO_CANONICAL.get(at, at),
                    "away_score": float(g["away_score"]),
                    "home_name": ABBR_TO_CANONICAL.get(ht, ht),
                    "home_score": float(g["home_score"]),
                    "date": _format_short_date(g["gameday"]),
                    "year": yr,
                    "week": wk,
                    "neutral": int(g["location"] == "Neutral"),
                    "away_short_rest": int(g["away_rest"] < 6) if pd.notna(g["away_rest"]) else 0,
                    "away_long_rest": int(g["away_rest"] > 10) if pd.notna(g["away_rest"]) else 0,
                    "home_short_rest": int(g["home_rest"] < 6) if pd.notna(g["home_rest"]) else 0,
                    "home_long_rest": int(g["home_rest"] > 10) if pd.notna(g["home_rest"]) else 0,
                    "close": pd.to_numeric(g["spread_line"], errors="coerce"),
                    "net_epa": (ho_tot - hd[0]) - (ao_tot - ad[0]),
                    "home_off_epa_matchup": ho_tot + ad[0],
                    "away_off_epa_matchup": -ao_tot - hd[0],
                    "home_pass_epa_matchup": ho_pass + ad[1],
                    "away_pass_epa_matchup": -ao_pass - hd[1],
                    "home_rush_epa_matchup": ho[2] + ad[2],
                    "away_rush_epa_matchup": -ao[2] - hd[2],
                    "qb_epa_diff": hqb - aqb,
                    "result": float(g["home_score"]) - float(g["away_score"]),
                }
            )
            team_qb_hist.setdefault((yr, ht), []).append(hqb)
            team_qb_hist.setdefault((yr, at), []).append(aqb)

        full_df = pd.DataFrame(rows)
        full_df.to_csv("historical_nfl_data_full.csv", index=False)
        model_df = full_df.drop(columns=["away_name", "home_name", "home_score", "away_score", "date"])
        model_df.to_csv("historical_nfl_data.csv", index=False)
        return model_df
