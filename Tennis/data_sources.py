"""
Zero-API-Key Data Ingestion for ATP & WTA Tennis.

Historical & Ongoing Match Data:
  - ATP Main Tour (2015-present): Tennismylife/TML-Database (yearly CSVs + ongoing_tourneys.csv)
  - ATP Bridge (Qualifying + Challengers): Aneeshers/tennis-sackmann-archive
  - WTA Main Tour (2015-2026): Aneeshers/tennis-sackmann-archive + official api.wtatennis.com
  - WTA Bridge (Qualifying + WTA 125 + ITF >=50k): Aneeshers/tennis-sackmann-archive

Live Daily Schedule, Scores & Odds:
  - ESPN Public Tennis JSON API (site.api.espn.com/apis/site/v2/sports/tennis/{atp,wta}/scoreboard)
"""

from __future__ import annotations

import concurrent.futures
import os
import re
import time
import unicodedata
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests

from odds import parse_american_odds

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".cache")

TML_BASE = "https://raw.githubusercontent.com/Tennismylife/TML-Database/master"
ARCHIVE_BASE = "https://raw.githubusercontent.com/Aneeshers/tennis-sackmann-archive/main"
ESPN_TENNIS_BASE = "https://site.api.espn.com/apis/site/v2/sports/tennis"
ESPN_CORE_BASE = "https://sports.core.api.espn.com/v2/sports/tennis/leagues"

HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; sports_models-tennis/1.0)"
}

ROUND_ORDER = {
    "Q1": 1, "Q2": 2, "Q3": 3, "Q4": 4, "RR": 5,
    "R128": 6, "R64": 7, "R32": 8, "R16": 9,
    "QF": 10, "SF": 11, "BR": 11, "F": 12,
}

GRAND_SLAM_KEYWORDS = (
    "australian open", "roland garros", "french open", "wimbledon", "us open", "u.s. open"
)

CLAY_KEYWORDS = (
    "roland garros", "french open", "monte carlo", "monte-carlo", "madrid", "rome",
    "internazionali", "barcelona", "munich", "hamburg", "geneva", "lyon", "estoril",
    "marrakech", "houston", "charleston", "stuttgart", "strasbourg", "rabat", "bogota",
    "buenos aires", "cordoba", "rio", "santiago", "bastad", "gstaad", "kitzbuhel",
    "umag", "palermo", "budapest", "bucharest", "belgrade", "rouen", "parma", "lausanne",
    "nordea open", "swiss open", "croatia open", "quito", "colina", "montevideo",
    "cali", "florianopolis", "lima", "guayaquil", "santa cruz", "tucuman", "barranquilla",
    "san luis potosi", "valencia", "bari", "makarska", "contrexeville", "grand est",
)

GRASS_KEYWORDS = (
    "wimbledon", "queen", "halle", "eastbourne", "nottingham", "birmingham",
    "hertogenbosch", "mallorca", "berlin", "bad homburg", "newport", "stuttgart open",
    "boss open", "terra wortmann", "cinch", "hsbc championships", "libema", "rothesay",
)

INDOOR_KEYWORDS = (
    "paris", "vienna", "basel", "rotterdam", "montpellier", "marseille", "metz",
    "stockholm", "antwerp", "sofia", "linz", "ostrava", "dallas", "turin",
    "astana", "almaty", "moscow", "st. petersburg", "gijon", "florence",
    "luxembourg", "cluj", "stuttgart", "finals", "next gen", "laver cup",
    "indoor", "open sud de france", "open 13", "erste bank", "swiss indoors",
    "rolex paris", "abn amro", "angers", "limoges", "andorra", "midland",
    "bergamo", "orleans", "brest", "pau", "cherbourg", "lille", "bratislava",
    "roanne", "rennes", "mouilleron", "helsinki",
)


def normalize_name(name: str) -> str:
    """Accent-stripped lowercase alphanumeric player key for cross-source matching."""
    if not isinstance(name, str):
        return ""
    s = unicodedata.normalize("NFKD", name)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().replace("-", " ").replace("'", "").replace(".", "")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def infer_surface(tourney_name: str, month: int | None = None) -> str:
    """Infer Hard / Clay / Grass from tournament name (with calendar fallback)."""
    low = (tourney_name or "").lower()
    for kw in GRASS_KEYWORDS:
        if kw in low:
            return "Grass"
    for kw in CLAY_KEYWORDS:
        if kw in low:
            return "Clay"
    if month == 6:
        return "Grass"
    if month in (4, 5):
        return "Clay"
    return "Hard"


def infer_indoor(row_indoor: Any, tourney_name: str, surface: str) -> int:
    """Return 1 for Indoor, 0 for Outdoor."""
    if isinstance(row_indoor, str):
        v = row_indoor.strip().upper()
        if v == "I":
            return 1
        if v == "O":
            return 0
    if surface == "Grass":
        return 0
    low = (tourney_name or "").lower()
    for kw in INDOOR_KEYWORDS:
        if kw in low:
            return 1
    return 0


def is_grand_slam(tourney_name: str) -> bool:
    low = (tourney_name or "").lower()
    return any(kw in low for kw in GRAND_SLAM_KEYWORDS)


EXCLUDED_TOURNEY_KEYWORDS = (
    "next gen",
    "nextgen",
)


def is_excluded_tournament(tourney_name: str) -> bool:
    """Return True for non-standard scoring events (e.g., Next Gen ATP Finals Fast4 4-game sets)."""
    low = (tourney_name or "").lower()
    return any(kw in low for kw in EXCLUDED_TOURNEY_KEYWORDS)


def _download_cached(url: str, cache_path: str, max_age_hours: float | None = None) -> str | None:
    """Download URL to cache_path if missing or stale; return path or None on 404/error."""
    os.makedirs(os.path.dirname(cache_path), exist_ok=True)
    if os.path.exists(cache_path) and os.path.getsize(cache_path) > 50:
        if max_age_hours is None:
            return cache_path
        age_h = (time.time() - os.path.getmtime(cache_path)) / 3600.0
        if age_h < max_age_hours:
            return cache_path
    try:
        resp = requests.get(url, headers=HTTP_HEADERS, timeout=20)
        if resp.status_code == 200 and len(resp.content) > 50:
            with open(cache_path, "wb") as f:
                f.write(resp.content)
            return cache_path
    except requests.RequestException:
        pass
    return cache_path if os.path.exists(cache_path) and os.path.getsize(cache_path) > 50 else None


def load_tour_history(
    tour: str,
    start_year: int = 2015,
    end_year: int | None = None,
    include_bridge: bool = True,
    refresh_current: bool = False,
) -> pd.DataFrame:
    """
    Download (with disk cache) and concatenate chronological main-tour + bridge match CSVs.
    """
    tour = tour.lower()
    now_year = datetime.now(PACIFIC_TZ).year
    if end_year is None:
        end_year = now_year

    tasks: list[tuple[str, str, float | None, int, bool]] = []
    for yr in range(start_year, end_year + 1):
        max_age = (0.0 if refresh_current else 6.0) if yr >= now_year else None
        if tour == "atp":
            url = f"{TML_BASE}/{yr}.csv"
            cpath = os.path.join(CACHE_DIR, "atp", f"{yr}.csv")
            tasks.append((url, cpath, max_age, yr, True))
            if include_bridge:
                burl = f"{ARCHIVE_BASE}/atp/atp_matches_qual_chall_{yr}.csv"
                bcpath = os.path.join(CACHE_DIR, "atp_qual_chall", f"{yr}.csv")
                tasks.append((burl, bcpath, max_age, yr, False))
        else:
            url = f"{ARCHIVE_BASE}/wta/wta_matches_{yr}.csv"
            cpath = os.path.join(CACHE_DIR, "wta", f"{yr}.csv")
            tasks.append((url, cpath, max_age, yr, True))
            if include_bridge:
                burl = f"{ARCHIVE_BASE}/wta/wta_matches_qual_itf_{yr}.csv"
                bcpath = os.path.join(CACHE_DIR, "wta_qual_itf", f"{yr}.csv")
                tasks.append((burl, bcpath, max_age, yr, False))

    # Also grab TML ongoing_tourneys.csv for live ATP season updates
    if tour == "atp" and end_year >= now_year:
        tasks.append((
            f"{TML_BASE}/ongoing_tourneys.csv",
            os.path.join(CACHE_DIR, "atp", "ongoing_tourneys.csv"),
            0.0 if refresh_current else 3.0,
            now_year,
            True,
        ))

    def _fetch(item):
        url, cpath, max_age, yr, is_main = item
        p = _download_cached(url, cpath, max_age_hours=max_age)
        return (p, yr, is_main)

    dfs = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for path, yr, is_main in ex.map(_fetch, tasks):
            if not path:
                continue
            try:
                d = pd.read_csv(path, low_memory=False)
            except Exception:
                continue
            if d.empty or "winner_name" not in d.columns:
                continue
            if tour == "wta" and not is_main and "tourney_level" in d.columns:
                lvl = d["tourney_level"].astype(str).str.strip()
                d = d[~lvl.isin(["10", "15", "25", "35"])].copy()
            d["season"] = yr
            d["is_main"] = is_main
            dfs.append(d)

    if not dfs:
        raise RuntimeError(f"Failed to load any historical match CSVs for {tour.upper()}.")

    df = pd.concat(dfs, ignore_index=True)

    # Deduplicate ongoing_tourneys vs yearly CSV if both contain the same match
    df["tourney_date"] = pd.to_datetime(
        df["tourney_date"].astype(str).str[:8], format="%Y%m%d", errors="coerce"
    )
    df = df.dropna(subset=["tourney_date", "winner_name", "loser_name"])
    df = df.drop_duplicates(
        subset=["tourney_date", "winner_name", "loser_name", "round", "is_main"],
        keep="first",
    )
    if "tourney_name" in df.columns:
        df = df[~df["tourney_name"].fillna("").map(is_excluded_tournament)].copy()

    df["round_num"] = df["round"].map(ROUND_ORDER).fillna(5)
    df["match_num"] = pd.to_numeric(df.get("match_num", 0), errors="coerce").fillna(0)
    df["surface"] = df["surface"].fillna("Hard").astype(str).str.strip()
    df.loc[~df["surface"].isin(["Hard", "Clay", "Grass"]), "surface"] = "Hard"

    score_str = df["score"].fillna("").astype(str)
    df["is_wo"] = score_str.str.contains(r"\bW/O\b|\bDEF\b|Walkover", case=False, regex=True)
    df["is_ret"] = score_str.str.contains(r"\bRET\b", case=False, regex=True)
    df = df[~df["is_wo"]].copy()

    df["best_of"] = pd.to_numeric(df.get("best_of", 3), errors="coerce").fillna(3).astype(int)
    if tour == "wta":
        df["best_of"] = 3

    df["tourney_key"] = (
        df["tourney_name"].fillna("").astype(str).str.lower().str.strip()
        + "_" + df["surface"].str.lower()
    )

    num_cols = [
        "winner_rank", "loser_rank", "winner_rank_points", "loser_rank_points",
        "winner_age", "loser_age", "winner_ht", "loser_ht", "minutes",
        "w_ace", "w_df", "w_svpt", "w_1stIn", "w_1stWon", "w_2ndWon",
        "l_ace", "l_df", "l_svpt", "l_1stIn", "l_1stWon", "l_2ndWon",
    ]
    for c in num_cols:
        if c in df.columns:
            df[c] = pd.to_numeric(df[c], errors="coerce")
        else:
            df[c] = np.nan

    if "indoor" not in df.columns:
        df["indoor"] = np.nan
    for c in ("winner_hand", "loser_hand", "winner_ioc", "loser_ioc", "tourney_level"):
        if c not in df.columns:
            df[c] = ""

    df["main_sort"] = df["is_main"].astype(int)
    df = df.sort_values(
        ["tourney_date", "main_sort", "tourney_id", "round_num", "match_num"]
    ).reset_index(drop=True)

    # Self-sustaining ESPN live backfill: append completed matches strictly through YESTERDAY
    # (prevents same-day lookahead during mid-day rebuilds)
    yesterday_dt = datetime.now(PACIFIC_TZ).date() - timedelta(days=1)
    if end_year >= yesterday_dt.year:
        max_csv_dt = df["tourney_date"].max().date()
        if max_csv_dt < yesterday_dt:
            espn_df = fetch_espn_completed_matches(tour, start_date=max_csv_dt, end_date=yesterday_dt)
            if not espn_df.empty:
                df = pd.concat([df, espn_df], ignore_index=True)
                df["_w_norm"] = df["winner_name"].map(normalize_name)
                df["_l_norm"] = df["loser_name"].map(normalize_name)
                df = df.drop_duplicates(
                    subset=["tourney_date", "_w_norm", "_l_norm"],
                    keep="first",
                ).drop(columns=["_w_norm", "_l_norm"])
                df["main_sort"] = df["is_main"].astype(int)
                df = df.sort_values(
                    ["tourney_date", "main_sort", "tourney_id", "round_num", "match_num"]
                ).reset_index(drop=True)

    return df


_WTA_PLAYER_IDS: dict[str, str] = {}


def get_wta_player_ids() -> dict[str, str]:
    """Return {normalized_name: wta_player_id} populated by fetch_espn_rankings('wta')."""
    return dict(_WTA_PLAYER_IDS)


def _get_json_with_retry(url: str, timeout: int = 20, attempts: int = 4) -> Any | None:
    """Fetch JSON with exponential backoff on transient HTTP/network failures."""
    last_err: Any = None
    for attempt in range(attempts):
        try:
            resp = requests.get(url, headers=HTTP_HEADERS, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
            last_err = f"HTTP {resp.status_code}"
        except Exception as exc:
            last_err = exc
        if attempt < attempts - 1:
            time.sleep(2 ** (attempt + 1))
    print(f"[TENNIS WARN] Failed to fetch {url} after {attempts} attempts ({last_err})")
    return None


def fetch_espn_rankings(tour: str) -> dict[str, tuple[float, float]]:
    """Fetch live rankings & points (Top-150 ESPN for ATP/WTA + Top-1000 official WTA API)."""
    tour = tour.lower()
    url = f"{ESPN_TENNIS_BASE}/{tour}/rankings"
    out: dict[str, tuple[float, float]] = {}
    data = _get_json_with_retry(url, timeout=15, attempts=3)
    if isinstance(data, dict):
        ranks = (data.get("rankings") or [{}])[0].get("ranks") or []
        for item in ranks:
            name = (item.get("athlete") or {}).get("displayName") or ""
            cur = item.get("current")
            pts = item.get("points")
            if name and cur is not None:
                k = normalize_name(name)
                r_val = float(cur)
                p_val = float(pts) if pts is not None and float(pts) > 0 else max(30.0, 11000.0 * (r_val ** -0.78))
                out[k] = (r_val, p_val)

    # Official WTA public rankings API covers Top 1,000+ (fixes unranked #151-#1000 WTA 125 / qualifying players)
    if tour == "wta":
        for pg in range(10):
            wta_url = (
                f"https://api.wtatennis.com/tennis/players/ranked"
                f"?page={pg}&pageSize=100&type=rankSingles&sort=asc&metric=SINGLES"
            )
            items = _get_json_with_retry(wta_url, timeout=20, attempts=4)
            if items is None:
                continue
            if not isinstance(items, list) or not items:
                break
            for item in items:
                pl_obj = item.get("player") or {}
                name = pl_obj.get("fullName") or ""
                pid = pl_obj.get("id")
                cur = item.get("ranking")
                pts = item.get("points")
                if name and cur is not None:
                    k = normalize_name(name)
                    r_val = float(cur)
                    p_val = float(pts) if pts is not None and float(pts) > 0 else max(10.0, 11000.0 * (r_val ** -0.78))
                    out[k] = (r_val, p_val)
                    if pid is not None:
                        _WTA_PLAYER_IDS[k] = str(pid)
    return out


def fetch_wta_player_itf_bridge(
    player_name: str,
    wta_pid: str,
    years: tuple[int, ...] = (2025, 2026),
    before_date: Any = None,
    min_prize: int = 35000,
) -> pd.DataFrame:
    """
    Fetch completed WTA 125 & ITF (W35+/W50+/W75+/W100) singles matches for a single player
    from api.wtatennis.com strictly for player-tracking state updates (is_main=False).
    """
    if not wta_pid:
        return pd.DataFrame()
    cutoff = pd.Timestamp(before_date).normalize() if before_date is not None else None
    rows: list[dict[str, Any]] = []
    for yr in years:
        url = f"https://api.wtatennis.com/tennis/players/{wta_pid}/matches?year={yr}&page=0&pageSize=100"
        payload = _get_json_with_retry(url, timeout=20, attempts=4)
        if not isinstance(payload, dict):
            continue
        matches = payload.get("matches") or []

        for m in matches:
            if m.get("s_d_flag") != "S":
                continue
            opp_obj = m.get("opponent")
            if not isinstance(opp_obj, dict) or not opp_obj.get("fullName"):
                continue
            scores = str(m.get("scores") or "").strip()
            if not scores:
                continue
            reason = str(m.get("reason_code") or "").strip().upper()
            if reason in ("W/O", "WO", "DEF"):
                continue
            lvl_raw = str(m.get("TournamentLevel") or "").strip().upper()
            prize = float(m.get("PrizeMoney") or 0)
            if lvl_raw == "WTA 125":
                lvl_code = "C"
            elif lvl_raw == "ITF" and prize >= min_prize:
                lvl_code = "F"
            else:
                continue

            dt_val = pd.to_datetime(str(m.get("StartDate") or "")[:10], errors="coerce")
            if pd.isna(dt_val):
                continue
            if cutoff is not None and dt_val.normalize() >= cutoff:
                continue

            w_flag = str(m.get("winner") or "").strip()
            opp_name = str(opp_obj["fullName"]).strip()
            if w_flag == "1":
                w_name, l_name = player_name, opp_name
                w_rk, l_rk = m.get("rank_1"), m.get("rank_2")
            elif w_flag == "2":
                w_name, l_name = opp_name, player_name
                w_rk, l_rk = m.get("rank_2"), m.get("rank_1")
            else:
                continue

            surf_raw = str(m.get("Surface") or "Hard").strip().title()
            surf = surf_raw if surf_raw in ("Hard", "Clay", "Grass") else "Hard"
            tname = str(m.get("TournamentName") or "ITF").strip()
            rnd_raw = str(m.get("round_name") or "R32").strip().upper()
            is_ret = reason in ("RET", "RETIRED")

            rows.append({
                "season": int(dt_val.year),
                "is_main": False,
                "tourney_id": f"wta_itf_{m.get('tourn_nbr', 0)}_{yr}",
                "tourney_name": tname,
                "surface": surf,
                "indoor": "I" if infer_indoor(None, tname, surf) else "O",
                "tourney_level": lvl_code,
                "tourney_date": dt_val,
                "tourney_key": f"{tname.lower()}_{surf.lower()}",
                "round": rnd_raw,
                "round_num": ROUND_ORDER.get(rnd_raw, 5),
                "match_num": 0,
                "best_of": 3,
                "winner_name": w_name,
                "loser_name": l_name,
                "score": f"{scores} RET" if is_ret else scores,
                "is_ret": is_ret,
                "winner_rank": pd.to_numeric(w_rk, errors="coerce"),
                "loser_rank": pd.to_numeric(l_rk, errors="coerce"),
                "winner_rank_points": np.nan,
                "loser_rank_points": np.nan,
                "winner_age": np.nan,
                "loser_age": np.nan,
                "winner_ht": np.nan,
                "loser_ht": np.nan,
                "winner_hand": "",
                "loser_hand": "",
                "minutes": np.nan,
                "w_ace": np.nan, "w_df": np.nan, "w_svpt": np.nan,
                "w_1stIn": np.nan, "w_1stWon": np.nan, "w_2ndWon": np.nan,
                "l_ace": np.nan, "l_df": np.nan, "l_svpt": np.nan,
                "l_1stIn": np.nan, "l_1stWon": np.nan, "l_2ndWon": np.nan,
            })

    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df = df.sort_values(["tourney_date", "round_num"]).reset_index(drop=True)
    return df


ESPN_ROUND_MAP = {
    "final": "F",
    "semifinal": "SF",
    "quarterfinal": "QF",
    "round of 16": "R16",
    "4th round": "R16",
    "round 4": "R16",
    "round of 32": "R32",
    "3rd round": "R32",
    "round 3": "R32",
    "round of 64": "R64",
    "2nd round": "R64",
    "round 2": "R64",
    "round of 128": "R128",
    "1st round": "R128",
    "round 1": "R128",
    "round robin": "RR",
    "qualifying 3rd round": "Q3",
    "qualifying 2nd round": "Q2",
    "qualifying 1st round": "Q1",
}


def _map_espn_round(raw_round: str) -> str:
    low = (raw_round or "").lower().strip()
    if low in ESPN_ROUND_MAP:
        return ESPN_ROUND_MAP[low]
    if "qual" in low:
        return "Q2"
    if "final" in low and "semi" not in low and "quarter" not in low:
        return "F"
    if "semi" in low:
        return "SF"
    if "quarter" in low:
        return "QF"
    return "R32"


def fetch_espn_completed_matches(
    tour: str,
    start_date: Any,
    end_date: Any,
) -> pd.DataFrame:
    """
    Fetch completed ATP or WTA singles matches from ESPN's public Tennis API
    between start_date and end_date (in monthly windows) in the same schema as load_tour_history.
    """
    tour = tour.lower()
    if isinstance(start_date, str):
        start_date = datetime.strptime(start_date, "%Y-%m-%d").date()
    if isinstance(end_date, str):
        end_date = datetime.strptime(end_date, "%Y-%m-%d").date()

    # Build monthly date windows
    windows: list[tuple[str, str]] = []
    cur_y, cur_m = start_date.year, start_date.month
    while (cur_y, cur_m) <= (end_date.year, end_date.month):
        s_dt = max(start_date, datetime(cur_y, cur_m, 1).date())
        next_y, next_m = (cur_y + 1, 1) if cur_m == 12 else (cur_y, cur_m + 1)
        e_dt = min(end_date, datetime(next_y, next_m, 1).date() - timedelta(days=1))
        windows.append((s_dt.strftime("%Y%m%d"), e_dt.strftime("%Y%m%d")))
        cur_y, cur_m = next_y, next_m

    def _fetch_window(win: tuple[str, str]):
        url = f"{ESPN_TENNIS_BASE}/{tour}/scoreboard?dates={win[0]}-{win[1]}"
        try:
            r = requests.get(url, headers=HTTP_HEADERS, timeout=15)
            if r.status_code == 200:
                return r.json().get("events") or []
        except requests.RequestException:
            pass
        return []

    seen_cids: set[str] = set()
    rows: list[dict[str, Any]] = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
        for events in ex.map(_fetch_window, windows):
            for ev in events:
                ev_id = str(ev.get("id") or "")
                tname = ev.get("name") or ev.get("shortName") or "Tournament"
                if is_excluded_tournament(tname):
                    continue
                slam = is_grand_slam(tname)
                ev_date_str = (ev.get("date") or "")[:10]
                try:
                    ev_month = int(ev_date_str[5:7])
                except Exception:
                    ev_month = None
                surf = infer_surface(tname, month=ev_month)
                ind = "I" if infer_indoor(None, tname, surf) else "O"

                for grp in ev.get("groupings") or []:
                    gname = ((grp.get("grouping") or {}).get("displayName") or "").lower()
                    if "singles" not in gname:
                        continue
                    if any(b in gname for b in ("doubles", "wheelchair", "junior", "boys", "girls", "legend")):
                        continue
                    if tour == "atp" and "women" in gname:
                        continue
                    if tour == "wta" and "men" in gname and "women" not in gname:
                        continue

                    for comp in grp.get("competitions") or []:
                        cid = str(comp.get("id") or "")
                        if not cid or cid in seen_cids:
                            continue
                        st_type = (comp.get("status") or {}).get("type") or {}
                        if (st_type.get("state") or "").lower() != "post":
                            continue
                        comps = comp.get("competitors") or []
                        if len(comps) != 2:
                            continue
                        if comps[0].get("winner"):
                            w_c, l_c = comps[0], comps[1]
                        elif comps[1].get("winner"):
                            w_c, l_c = comps[1], comps[0]
                        else:
                            continue

                        w_name = (w_c.get("athlete") or {}).get("displayName") or ""
                        l_name = (l_c.get("athlete") or {}).get("displayName") or ""
                        if not w_name or not l_name or "TBD" in (w_name.upper(), l_name.upper()):
                            continue

                        st_desc = (st_type.get("shortDetail") or st_type.get("description") or "").lower()
                        if "walkover" in st_desc or "w/o" in st_desc:
                            continue
                        is_ret = ("ret" in st_desc) or ("retired" in st_desc)

                        # Format score in winner-loser order
                        score_str = _format_espn_score([w_c, l_c]).replace(",", "")
                        raw_dt = (comp.get("startDate") or comp.get("date") or ev_date_str)[:10]
                        dt_val = pd.to_datetime(raw_dt, errors="coerce")
                        if pd.isna(dt_val) or dt_val.date() < start_date or dt_val.date() > end_date:
                            continue

                        rnd_raw = (comp.get("round") or {}).get("displayName") or ""
                        rnd_code = _map_espn_round(rnd_raw)
                        is_qual = rnd_code.startswith("Q")
                        lvl = "G" if slam else ("M" if any(k in tname.lower() for k in ("1000", "masters", "indian wells", "miami", "madrid", "rome", "cincinnati", "canada", "montreal", "toronto", "shanghai", "paris", "beijing", "wuhan", "doha", "dubai")) else "A")
                        bo = 5 if (tour == "atp" and slam and not is_qual) else 3

                        seen_cids.add(cid)
                        rows.append({
                            "season": int(dt_val.year),
                            "is_main": not is_qual,
                            "tourney_id": f"espn_{ev_id}",
                            "tourney_name": tname,
                            "surface": surf,
                            "indoor": ind,
                            "tourney_level": lvl,
                            "tourney_date": dt_val,
                            "tourney_key": f"{tname.lower().strip()}_{surf.lower()}",
                            "match_num": int(cid) if cid.isdigit() else 0,
                            "round": rnd_code,
                            "round_num": ROUND_ORDER.get(rnd_code, 6),
                            "best_of": bo,
                            "winner_name": w_name,
                            "loser_name": l_name,
                            "score": score_str,
                            "is_wo": False,
                            "is_ret": is_ret,
                            "winner_rank": np.nan, "loser_rank": np.nan,
                            "winner_rank_points": np.nan, "loser_rank_points": np.nan,
                            "winner_age": np.nan, "loser_age": np.nan,
                            "winner_ht": np.nan, "loser_ht": np.nan,
                            "winner_hand": "", "loser_hand": "",
                            "winner_ioc": "", "loser_ioc": "",
                            "minutes": np.nan,
                            "w_ace": np.nan, "w_df": np.nan, "w_svpt": np.nan, "w_1stIn": np.nan, "w_1stWon": np.nan, "w_2ndWon": np.nan,
                            "l_ace": np.nan, "l_df": np.nan, "l_svpt": np.nan, "l_1stIn": np.nan, "l_1stWon": np.nan, "l_2ndWon": np.nan,
                        })

    if not rows:
        return pd.DataFrame()
    return pd.DataFrame(rows)


PINNACLE_TENNIS_BASE = "https://guest.api.arcadia.pinnacle.com/0.1/sports/33"


def _name_variants(raw_name: str) -> set[str]:
    """Return normalized name variants (including reversed 2-word Asian name order)."""
    k = normalize_name(raw_name)
    out = {k} if k else set()
    parts = k.split()
    if len(parts) == 2:
        out.add(f"{parts[1]} {parts[0]}")
    return out


def fetch_pinnacle_tennis_odds() -> dict[tuple[str, str], tuple[int, int]]:
    """
    Fetch live pre-match ATP & WTA singles American moneylines from Pinnacle's
    public guest API (zero API key). Returns {(norm_a, norm_b): (ml_a, ml_b)}.
    """
    odds_map: dict[tuple[str, str], tuple[int, int]] = {}
    try:
        r_mu = requests.get(f"{PINNACLE_TENNIS_BASE}/matchups", headers=HTTP_HEADERS, timeout=12)
        r_mk = requests.get(f"{PINNACLE_TENNIS_BASE}/markets/straight", headers=HTTP_HEADERS, timeout=12)
        if r_mu.status_code != 200 or r_mk.status_code != 200:
            return odds_map
        matchups = r_mu.json() or []
        markets = r_mk.json() or []
    except Exception:
        return odds_map

    ml_by_id: dict[int, tuple[int, int]] = {}
    for m in markets:
        if m.get("type") == "moneyline" and m.get("period") == 0 and not m.get("isAlternate"):
            prices = {p.get("designation"): p.get("price") for p in (m.get("prices") or [])}
            h_ml = parse_american_odds(prices.get("home"))
            a_ml = parse_american_odds(prices.get("away"))
            if h_ml is not None and a_ml is not None:
                ml_by_id[m["matchupId"]] = (h_ml, a_ml)

    for mu in matchups:
        mid = mu.get("id")
        if mid not in ml_by_id or mu.get("isLive"):
            continue
        lg = ((mu.get("league") or {}).get("name") or "").lower()
        if "doubles" in lg:
            continue
        parts = mu.get("participants") or []
        if len(parts) != 2:
            continue
        names = {p.get("alignment"): (p.get("name") or "") for p in parts}
        h_name, a_name = names.get("home", ""), names.get("away", "")
        if not h_name or not a_name or "/" in h_name or "/" in a_name:
            continue
        h_ml, a_ml = ml_by_id[mid]
        for hv in _name_variants(h_name):
            for av in _name_variants(a_name):
                odds_map[(hv, av)] = (h_ml, a_ml)
                odds_map[(av, hv)] = (a_ml, h_ml)

    return odds_map


def _lookup_pinnacle_ml(
    pinnacle_map: dict[tuple[str, str], tuple[int, int]],
    player_a: str,
    player_b: str,
) -> tuple[int | None, int | None]:
    for va in _name_variants(player_a):
        for vb in _name_variants(player_b):
            if (va, vb) in pinnacle_map:
                return pinnacle_map[(va, vb)]
    return None, None


def _extract_espn_odds(comp: dict, tour: str, event_id: str) -> tuple[int | None, int | None, str | None]:
    """
    Extract pre-match American moneylines (player_a_ml, player_b_ml, provider) from
    an ESPN competition payload (or Core API fallback if Preview and missing).
    """
    odds_list = comp.get("odds") or []
    if not odds_list:
        status_state = (comp.get("status", {}).get("type", {}).get("state") or "").lower()
        if status_state == "pre" and event_id and comp.get("id"):
            try:
                url = f"{ESPN_CORE_BASE}/{tour}/events/{event_id}/competitions/{comp['id']}/odds?lang=en&region=us"
                r = requests.get(url, headers=HTTP_HEADERS, timeout=6)
                if r.status_code == 200:
                    odds_list = r.json().get("items") or []
            except requests.RequestException:
                pass

    for item in odds_list:
        if not isinstance(item, dict):
            continue
        provider = (item.get("provider") or {}).get("name") or "ESPN/DK"
        home_ml = parse_american_odds((item.get("homeTeamOdds") or {}).get("moneyLine"))
        away_ml = parse_american_odds((item.get("awayTeamOdds") or {}).get("moneyLine"))
        if home_ml is not None and away_ml is not None:
            return home_ml, away_ml, provider
    return None, None, None


def _format_espn_score(competitors: list[dict]) -> str:
    """Format ESPN linescores into readable set score (e.g., '6-4, 6-3')."""
    if len(competitors) != 2:
        return ""
    ls0 = competitors[0].get("linescores") or []
    ls1 = competitors[1].get("linescores") or []
    sets = []
    for a, b in zip(ls0, ls1):
        va = a.get("value")
        vb = b.get("value")
        if va is None or vb is None:
            continue
        tb = a.get("tiebreak") or b.get("tiebreak")
        if tb is not None:
            sets.append(f"{int(va)}-{int(vb)}({int(tb)})")
        else:
            sets.append(f"{int(va)}-{int(vb)}")
    return ", ".join(sets)


def fetch_espn_slate(
    tour: str,
    slate_date: str | None = None,
    days_ahead: int = 2,
    pinnacle_map: dict[tuple[str, str], tuple[int, int]] | None = None,
) -> list[dict[str, Any]]:
    """
    Fetch ATP or WTA singles matches from ESPN's public tennis scoreboard API
    for [slate_date, slate_date + days_ahead].
    """
    tour = tour.lower()
    today_pt = datetime.now(PACIFIC_TZ).date()
    if slate_date is None:
        dt0 = today_pt
        dt1 = dt0 + timedelta(days=days_ahead)
        url = f"{ESPN_TENNIS_BASE}/{tour}/scoreboard"
    else:
        dt0 = datetime.strptime(slate_date, "%Y-%m-%d").date()
        dt1 = dt0 + timedelta(days=days_ahead)
        # Include tournaments that started up to 14 days earlier (e.g. Week 2 of Grand Slams)
        ev_start = dt0 - timedelta(days=14)
        url = f"{ESPN_TENNIS_BASE}/{tour}/scoreboard?dates={ev_start.strftime('%Y%m%d')}-{dt1.strftime('%Y%m%d')}"
    try:
        resp = requests.get(url, headers=HTTP_HEADERS, timeout=15)
        resp.raise_for_status()
        payload = resp.json()
    except Exception as exc:
        print(f"[WARN] ESPN {tour.upper()} scoreboard fetch failed: {exc}")
        return []

    if pinnacle_map is None and dt0 == today_pt:
        pinnacle_map = fetch_pinnacle_tennis_odds()

    matches: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for ev in payload.get("events") or []:
        event_id = str(ev.get("id") or "")
        tourney_name = ev.get("name") or ev.get("shortName") or "Tournament"
        if is_excluded_tournament(tourney_name):
            continue
        surface = infer_surface(tourney_name, month=dt0.month)
        indoor = infer_indoor(None, tourney_name, surface)
        slam = is_grand_slam(tourney_name)

        for grp in ev.get("groupings") or []:
            gname = ((grp.get("grouping") or {}).get("displayName") or "").lower()
            # Strictly singles only (skip Doubles / Mixed / Wheelchair / Junior)
            if "singles" not in gname:
                continue
            if any(bad in gname for bad in ("doubles", "wheelchair", "junior", "boys", "girls", "legend")):
                continue
            if tour == "atp" and "women" in gname:
                continue
            if tour == "wta" and "men" in gname and "women" not in gname:
                continue

            for comp in grp.get("competitions") or []:
                cid = str(comp.get("id") or "")
                if not cid or cid in seen_ids:
                    continue
                comps = comp.get("competitors") or []
                if len(comps) != 2:
                    continue

                p_a = (comps[0].get("athlete") or {}).get("displayName") or ""
                p_b = (comps[1].get("athlete") or {}).get("displayName") or ""
                if not p_a or not p_b or "TBD" in (p_a.upper(), p_b.upper()):
                    continue

                # Determine status
                st_type = (comp.get("status") or {}).get("type") or {}
                st_state = (st_type.get("state") or "pre").lower()
                st_desc = st_type.get("shortDetail") or st_type.get("description") or "Scheduled"
                if st_state == "post":
                    status = "Final"
                elif st_state == "in":
                    status = "Live"
                else:
                    status = "Preview"

                # Round & Best-of
                rnd_name = (comp.get("round") or {}).get("displayName") or ""
                is_qual = "qual" in rnd_name.lower()
                best_of = 5 if (tour == "atp" and slam and not is_qual) else 3

                # Winner if final
                winner_side = None
                if status == "Final":
                    if comps[0].get("winner"):
                        winner_side = "A"
                    elif comps[1].get("winner"):
                        winner_side = "B"

                # Match date/time
                start_iso = comp.get("startDate") or comp.get("date") or ""
                match_date_str = start_iso[:10] if len(start_iso) >= 10 else dt0.strftime("%Y-%m-%d")

                # Keep only today + upcoming matches (drop previous days' finals)
                try:
                    mdate = datetime.strptime(match_date_str, "%Y-%m-%d").date()
                    if mdate < dt0 or mdate > dt1 + timedelta(days=1):
                        continue
                except ValueError:
                    pass

                # Odds: Pinnacle Guest API pre-match ONLY (never Live in-play or Final)
                ml_a, ml_b, provider = None, None, None
                if pinnacle_map and status == "Preview":
                    ml_a, ml_b = _lookup_pinnacle_ml(pinnacle_map, p_a, p_b)
                    if ml_a is not None and ml_b is not None:
                        provider = "Pinnacle"
                if ml_a is None and status == "Preview":
                    ml_a, ml_b, provider = _extract_espn_odds(comp, tour, event_id)

                seen_ids.add(cid)
                matches.append({
                    "match_id": f"{tour}_{cid}",
                    "tour": tour.upper(),
                    "event_id": event_id,
                    "tournament": tourney_name,
                    "surface": surface,
                    "indoor": bool(indoor),
                    "round": rnd_name or "Main Draw",
                    "best_of": best_of,
                    "match_date": match_date_str,
                    "start_time": start_iso,
                    "status": status,
                    "status_detail": st_desc,
                    "player_a": p_a,
                    "player_b": p_b,
                    "score": _format_espn_score(comps),
                    "winner_side": winner_side,
                    "ml_a": ml_a,
                    "ml_b": ml_b,
                    "odds_provider": provider,
                })

    # Sort: Live first, then Preview by start_time, then Final
    order = {"Live": 0, "Preview": 1, "Final": 2}
    matches.sort(key=lambda m: (order.get(m["status"], 1), m["start_time"], m["tournament"], m["player_a"]))
    return matches
