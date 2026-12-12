"""
Zero-API-Key Golf Data Layer.

Sources:
  1. ESPN Public Golf API:
     - Historical & current-season round-by-round stroke-play leaderboards across:
         * PGA Tour (`pga`)
         * DP World Tour (`eur`)
         * Korn Ferry Tour (`ntw`)
     - Current PGA Tour tournament scoreboard / field / status.
  2. PGA Tour Public Pages (`pgatour.com` embedded Next.js JSON):
     - Live FanDuel outright winner odds (`oddsToWin`) & tournament field.
     - Current-season 4-component Strokes Gained splits (`OTT`, `APP`, `ARG`, `Putt`, `Total`)
       plus Driving Distance and Driving Accuracy for player profile display.
"""

from __future__ import annotations

import json
import os
import re
import unicodedata
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from typing import Any

import numpy as np
import requests

from odds import parse_american_odds

SESSION = requests.Session()
SESSION.headers.update(
    {
        "User-Agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
        )
    }
)

ESPN_SCOREBOARD_URL = "https://site.api.espn.com/apis/site/v2/sports/golf/{tour}/scoreboard"
PGATOUR_LEADERBOARD_URL = "https://www.pgatour.com/leaderboard"
PGATOUR_STAT_URL = "https://www.pgatour.com/stats/detail/{stat_id}"

PGATOUR_STAT_IDS = {
    "sg_total": "02675",
    "sg_ott": "02567",
    "sg_app": "02568",
    "sg_arg": "02569",
    "sg_putt": "02564",
    "driving_dist": "101",
    "driving_acc": "102",
}

CACHE_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".cache")


def normalize_player_name(name: str) -> str:
    """Normalize player name across ESPN and PGA Tour (strips accents, punctuation, suffixes)."""
    if not name:
        return ""
    # Strip diacritics (e.g., Ludvig Åberg -> Ludvig Aberg, Nicolai Højgaard -> Nicolai Hojgaard)
    s = unicodedata.normalize("NFKD", name)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    s = s.lower().strip()
    # Handle Norwegian/Danish ø -> o
    s = s.replace("ø", "o").replace("æ", "ae").replace("ß", "ss")
    s = re.sub(r"\b(jr|sr|ii|iii|iv)\b\.?", "", s)
    s = re.sub(r"[^a-z0-9 ]", " ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def normalize_event_name(name: str) -> str:
    """Normalize tournament name across years."""
    s = name.lower().strip()
    s = re.sub(r"\b20\d\d\b", "", s)
    s = re.sub(r"\bpresented by.*$", "", s)
    s = re.sub(r"\bhosted by.*$", "", s)
    s = re.sub(r"[^a-z0-9 ]", "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _fetch_espn_season(tour: str, year: int, use_cache: bool = True) -> list[dict[str, Any]]:
    """Fetch and compact a single tour-season from ESPN public scoreboard API."""
    current_year = datetime.now().year
    cache_path = os.path.join(CACHE_DIR, f"espn_{tour}_{year}.json")

    # Cache past completed seasons indefinitely; always refresh current season
    if use_cache and year < current_year and os.path.exists(cache_path):
        with open(cache_path, encoding="utf-8") as f:
            return json.load(f)

    url = ESPN_SCOREBOARD_URL.format(tour=tour)
    resp = SESSION.get(url, params={"dates": str(year)}, timeout=30)
    resp.raise_for_status()
    data = resp.json()

    compact: list[dict[str, Any]] = []
    for ev in data.get("events", []):
        status = ev.get("status", {}).get("type", {}).get("name", "")
        comp = (ev.get("competitions") or [{}])[0]
        players = []
        for c in comp.get("competitors", []):
            ath = c.get("athlete", {})
            rounds = []
            for ls in c.get("linescores", []):
                v = ls.get("value")
                if v is not None and 50 <= v <= 100:
                    rounds.append(float(v))
            players.append(
                {
                    "id": str(c.get("id", "")),
                    "name": ath.get("displayName", ""),
                    "norm_name": normalize_player_name(ath.get("displayName", "")),
                    "order": c.get("order"),
                    "score": c.get("score"),
                    "rounds": rounds,
                }
            )
        compact.append(
            {
                "tour": tour,
                "year": year,
                "id": str(ev.get("id", "")),
                "name": ev.get("name", ""),
                "event_key": normalize_event_name(ev.get("name", "")),
                "date": (ev.get("date") or "")[:10],
                "status": status,
                "players": players,
            }
        )

    if use_cache and year < current_year:
        os.makedirs(CACHE_DIR, exist_ok=True)
        with open(cache_path, "w", encoding="utf-8") as f:
            json.dump(compact, f)

    return compact


def load_historical_events(
    pga_years: list[int] | None = None,
    dpwt_years: list[int] | None = None,
    kft_years: list[int] | None = None,
    use_cache: bool = True,
) -> list[dict[str, Any]]:
    """
    Concurrently fetch and filter completed stroke-play tournaments across PGA, DPWT, and KFT.
    Filters out team formats (e.g., Zurich Classic) and match play.
    """
    now_yr = datetime.now().year
    if pga_years is None:
        pga_years = list(range(now_yr - 3, now_yr + 1))
    if dpwt_years is None:
        dpwt_years = list(range(now_yr - 2, now_yr + 1))
    if kft_years is None:
        kft_years = list(range(now_yr - 2, now_yr + 1))

    targets = (
        [("pga", y) for y in pga_years]
        + [("eur", y) for y in dpwt_years]
        + [("ntw", y) for y in kft_years]
    )

    all_events: list[dict[str, Any]] = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {
            pool.submit(_fetch_espn_season, tour, yr, use_cache): (tour, yr)
            for tour, yr in targets
        }
        for fut in as_completed(futs):
            tour, yr = futs[fut]
            try:
                raw_events = fut.result()
            except Exception as exc:
                print(f"  [WARN] Failed to fetch ESPN {tour} {yr}: {exc}")
                continue

            for ev in raw_events:
                if ev["status"] != "STATUS_FINAL":
                    continue
                players = [p for p in ev["players"] if len(p["rounds"]) >= 1]
                if len(players) < 20:
                    continue
                # Exclude team best-ball / alternate-shot events (e.g. Zurich Classic avg R1 < 64.5)
                r1_scores = [p["rounds"][0] for p in players if p["rounds"]]
                if not r1_scores or float(np.mean(r1_scores)) < 64.5:
                    continue
                max_rounds = max(len(p["rounds"]) for p in players)
                if max_rounds < 3:
                    continue
                ev["players"] = players
                ev["max_rounds"] = max_rounds
                all_events.append(ev)

    all_events.sort(key=lambda x: (x["date"], x["tour"], x["id"]))
    return all_events


def _extract_next_data(html: str) -> dict[str, Any]:
    m = re.search(r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', html)
    if not m:
        return {}
    return json.loads(m.group(1))


_ELIM_STATUSES = {"CUT", "MC", "WD", "DQ", "MDF"}


def fetch_espn_pga_leaderboard_statuses(event_id: str) -> dict[str, dict[str, str | None]]:
    """Fetch per-player CUT/WD/DQ status and official tie position (e.g. T10) from ESPN leaderboard API."""
    if not event_id:
        return {}
    url = f"https://site.web.api.espn.com/apis/site/v2/sports/golf/leaderboard?league=pga&event={event_id}"
    try:
        resp = SESSION.get(url, timeout=15)
        resp.raise_for_status()
        events = resp.json().get("events") or []
    except Exception:
        return {}
    if not events:
        return {}
    comp = (events[0].get("competitions") or [{}])[0]
    out: dict[str, dict[str, str | None]] = {}
    for c in comp.get("competitors") or []:
        pname = (c.get("athlete") or {}).get("displayName") or ""
        if not pname:
            continue
        st = c.get("status") or {}
        st_type = st.get("type") or {}
        short_det = str(st_type.get("shortDetail") or st.get("displayValue") or "").strip().upper()
        st_name = str(st_type.get("name") or "").strip().upper()
        elim_status: str | None = None
        if short_det in _ELIM_STATUSES:
            elim_status = "CUT" if short_det == "MC" else short_det
        elif st_name == "STATUS_CUT":
            elim_status = "CUT"
        elif "WD" in st_name or "WITHDRAW" in st_name:
            elim_status = "WD"
        elif "DQ" in st_name or "DISQUAL" in st_name:
            elim_status = "DQ"
        pos_disp = str((st.get("position") or {}).get("displayName") or "").strip()
        if elim_status or not pos_disp or pos_disp == "-":
            pos_disp = None
        out[normalize_player_name(pname)] = {"status": elim_status, "pos": pos_disp}
    return out


def fetch_espn_current_pga_event() -> dict[str, Any] | None:
    """Fetch the active/upcoming PGA Tour event from ESPN scoreboard."""
    resp = SESSION.get(ESPN_SCOREBOARD_URL.format(tour="pga"), timeout=15)
    resp.raise_for_status()
    data = resp.json()
    events = data.get("events", [])
    if not events:
        return None

    ev = events[0]
    comp = (ev.get("competitions") or [{}])[0]
    status_obj = ev.get("status", {}).get("type", {})
    state = status_obj.get("state", "pre")  # "pre", "in", "post"
    event_id = str(ev.get("id", ""))
    lb_statuses = fetch_espn_pga_leaderboard_statuses(event_id) if state in ("in", "post") else {}

    field = []
    winner_name = None
    for c in comp.get("competitors", []):
        ath = c.get("athlete", {})
        pname = ath.get("displayName", "")
        norm = normalize_player_name(pname)
        lb_info = lb_statuses.get(norm, {})
        if c.get("order") == 1 and state == "post":
            winner_name = pname
        field.append(
            {
                "espn_id": str(c.get("id", "")),
                "name": pname,
                "norm_name": norm,
                "order": c.get("order"),
                "score": c.get("score"),
                "status": lb_info.get("status"),
                "pos": lb_info.get("pos"),
            }
        )

    return {
        "espn_event_id": event_id,
        "name": ev.get("name", "PGA Tour Event"),
        "date": (ev.get("date") or "")[:10],
        "end_date": (ev.get("endDate") or "")[:10],
        "state": state,  # "pre", "in", "post"
        "status_detail": status_obj.get("shortDetail") or status_obj.get("description") or state,
        "winner": winner_name,
        "field": field,
    }


def fetch_pgatour_live_odds() -> dict[str, Any]:
    """
    Fetch live FanDuel American outright winner odds and player roster from pgatour.com/leaderboard.
    Matches the tournament metadata strictly to the PGA Tour ('R...') tournamentId used by oddsToWin.
    """
    resp = SESSION.get(PGATOUR_LEADERBOARD_URL, timeout=15)
    resp.raise_for_status()
    nd = _extract_next_data(resp.text)
    queries = (
        nd.get("props", {})
        .get("pageProps", {})
        .get("dehydratedState", {})
        .get("queries", [])
    )

    pga_tid = None
    tournament_info: dict[str, Any] = {}
    tournaments_by_id: dict[str, dict[str, Any]] = {}
    name_by_pid: dict[str, str] = {}
    odds_by_pid: dict[str, int] = {}
    odds_book = "FanDuel"

    for q in queries:
        qk = q.get("queryKey", [])
        key_name = qk[0] if qk else None
        data = q.get("state", {}).get("data")
        if not isinstance(data, dict):
            continue

        if key_name == "oddsToWin":
            if len(qk) > 1 and isinstance(qk[1], dict):
                pga_tid = qk[1].get("tournamentId")
            otw_id = str(data.get("oddsToWinId", ""))
            if "fanduel" in otw_id.lower():
                odds_book = "FanDuel"
            elif "draftkings" in otw_id.lower():
                odds_book = "DraftKings"
            for p in data.get("players", []):
                pid = str(p.get("playerId", ""))
                parsed = parse_american_odds(p.get("odds"))
                if pid and parsed is not None:
                    odds_by_pid[pid] = parsed

        elif key_name == "tournament":
            tid = data.get("tournamentId") or (qk[1].get("id") if len(qk) > 1 and isinstance(qk[1], dict) else None)
            if tid:
                tournaments_by_id[str(tid)] = data

        elif key_name == "leaderboard":
            for p in data.get("players", []):
                pl = p.get("player", {})
                pid = str(pl.get("id", ""))
                if pid and pl.get("displayName"):
                    name_by_pid[pid] = pl["displayName"]

    if pga_tid and pga_tid in tournaments_by_id:
        tournament_info = tournaments_by_id[pga_tid]

    # Map normalized player name -> {name, pga_id, american_odds}
    odds_by_norm_name: dict[str, dict[str, Any]] = {}
    for pid, am_odds in odds_by_pid.items():
        pname = name_by_pid.get(pid, "")
        if pname:
            nm = normalize_player_name(pname)
            odds_by_norm_name[nm] = {
                "pga_id": pid,
                "name": pname,
                "american_odds": am_odds,
            }

    return {
        "tournament_id": pga_tid,
        "tournament_name": tournament_info.get("tournamentName"),
        "location": tournament_info.get("tournamentLocation"),
        "status": tournament_info.get("tournamentStatus"),
        "book": odds_book,
        "odds_by_norm_name": odds_by_norm_name,
        "raw_count": len(odds_by_pid),
    }


def _fetch_single_sg_stat(key: str, stat_id: str) -> tuple[str, dict[str, float]]:
    url = PGATOUR_STAT_URL.format(stat_id=stat_id)
    resp = SESSION.get(url, timeout=15)
    resp.raise_for_status()
    nd = _extract_next_data(resp.text)
    queries = (
        nd.get("props", {})
        .get("pageProps", {})
        .get("dehydratedState", {})
        .get("queries", [])
    )
    out: dict[str, float] = {}
    for q in queries:
        qk = q.get("queryKey", [])
        if qk and qk[0] == "statDetails":
            rows = (q.get("state", {}).get("data") or {}).get("rows", [])
            for row in rows:
                nm = normalize_player_name(row.get("playerName", ""))
                stats = row.get("stats", [])
                if nm and stats:
                    raw_val = str(stats[0].get("statValue", "")).replace("%", "").replace(",", "").strip()
                    try:
                        out[nm] = float(raw_val)
                    except ValueError:
                        pass
            break
    return key, out


def fetch_pgatour_sg_splits() -> dict[str, dict[str, float]]:
    """
    Concurrently fetch current-season PGA Tour 4-component Strokes Gained splits
    (OTT, APP, ARG, Putt, Total) + Driving Distance & Accuracy.
    Returns dict keyed by normalized player name.
    """
    splits: dict[str, dict[str, float]] = {}
    with ThreadPoolExecutor(max_workers=5) as pool:
        futs = [pool.submit(_fetch_single_sg_stat, k, sid) for k, sid in PGATOUR_STAT_IDS.items()]
        for fut in as_completed(futs):
            try:
                key, data_map = fut.result()
                for nm, val in data_map.items():
                    splits.setdefault(nm, {})[key] = val
            except Exception as exc:
                print(f"  [WARN] Failed fetching PGA Tour SG stat: {exc}")
    return splits
