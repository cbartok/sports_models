"""
Lightweight running W-L-P performance tracker (zero per-game archive bloat).

Stores ONLY:
  - tracking/record.json : cumulative W-L-P totals + currently ungraded pending games
                           (games are immediately removed from `pending` once graded)
  - tracking/RECORD.md   : clean GitHub-readable scoreboard table
"""

import argparse
import csv
import json
import math
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECORD_JSON = os.path.join(REPO_ROOT, "tracking", "record.json")
RECORD_MD = os.path.join(REPO_ROOT, "tracking", "RECORD.md")
GRADED_SPREADS_CSV = os.path.join(REPO_ROOT, "tracking", "graded_spreads.csv")
GRADED_MLB_CSV = os.path.join(REPO_ROOT, "tracking", "graded_mlb.csv")
GRADED_GOLF_CSV = os.path.join(REPO_ROOT, "tracking", "graded_golf.csv")
GRADED_TENNIS_CSV = os.path.join(REPO_ROOT, "tracking", "graded_tennis.csv")

SPREAD_LOG_CAPS = {"cbb": 1500, "cfb": 800, "nfl": 600, "nba": 1500}
MLB_LOG_CAP = 1500
GOLF_LOG_CAP = 150
TENNIS_LOG_CAP = 2000

SPREAD_LOG_FIELDS = [
    "date", "sport", "away_name", "home_name", "neutral",
    "spread", "prediction", "edge", "away_score", "home_score", "actual_margin", "outcome",
]
MLB_LOG_FIELDS = [
    "date", "game_pk", "away_abbr", "home_abbr",
    "best_side", "best_ml", "best_ev", "away_score", "home_score", "outcome", "units",
]
GOLF_LOG_FIELDS = [
    "date", "event_id", "tournament", "field_size", "winner",
    "winner_model_rank", "winner_market_rank", "model_ll", "market_novig_ll",
    "disagreement_pairs", "disagreement_h2h_pct",
    "ev_picks", "ev_wins", "ev_expected_wins", "ev_units",
    "ev_avg_finish", "ev_top10", "ev_top20",
]
TENNIS_LOG_FIELDS = [
    "date", "match_id", "tour", "tournament", "player_a", "player_b",
    "best_bet_player", "best_ml", "best_ev", "score", "outcome", "units",
]


def _append_spread_log(new_rows: list[dict]) -> None:
    """Append graded spread games to tracking/graded_spreads.csv with per-sport rolling caps."""
    if not new_rows:
        return
    existing: list[dict] = []
    if os.path.exists(GRADED_SPREADS_CSV):
        with open(GRADED_SPREADS_CSV, encoding="utf-8", newline="") as f:
            existing = list(csv.DictReader(f))

    seen = {
        (str(r["date"]), str(r["sport"]), *sorted([str(r["away_name"]), str(r["home_name"])]))
        for r in existing
    }
    for r in new_rows:
        k = (str(r["date"]), str(r["sport"]), *sorted([str(r["away_name"]), str(r["home_name"])]))
        if k not in seen:
            existing.append({fld: r[fld] for fld in SPREAD_LOG_FIELDS})
            seen.add(k)

    # Enforce per-sport rolling window (keep most recent N games per sport)
    by_sport: dict[str, list[dict]] = {"cbb": [], "cfb": [], "nfl": [], "nba": []}
    for r in existing:
        sp = r.get("sport", "")
        if sp in by_sport:
            by_sport[sp].append(r)

    trimmed: list[dict] = []
    for sp, rows in by_sport.items():
        cap = SPREAD_LOG_CAPS.get(sp, 1000)
        trimmed.extend(rows[-cap:])
    trimmed.sort(key=lambda r: (r["date"], r["sport"], r["away_name"]))

    os.makedirs(os.path.dirname(GRADED_SPREADS_CSV), exist_ok=True)
    with open(GRADED_SPREADS_CSV, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=SPREAD_LOG_FIELDS)
        w.writeheader()
        w.writerows(trimmed)


def _append_mlb_log(new_rows: list[dict]) -> None:
    """Append graded MLB official-lineup games to tracking/graded_mlb.csv with rolling cap."""
    if not new_rows:
        return
    existing: list[dict] = []
    if os.path.exists(GRADED_MLB_CSV):
        with open(GRADED_MLB_CSV, encoding="utf-8", newline="") as f:
            existing = list(csv.DictReader(f))

    seen = {str(r["game_pk"]) for r in existing}
    for r in new_rows:
        pk = str(r["game_pk"])
        if pk not in seen:
            existing.append({fld: r[fld] for fld in MLB_LOG_FIELDS})
            seen.add(pk)

    trimmed = existing[-MLB_LOG_CAP:]
    os.makedirs(os.path.dirname(GRADED_MLB_CSV), exist_ok=True)
    with open(GRADED_MLB_CSV, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=MLB_LOG_FIELDS)
        w.writeheader()
        w.writerows(trimmed)


def _append_golf_log(new_rows: list[dict]) -> None:
    """Append graded PGA Tour tournaments to tracking/graded_golf.csv with rolling cap."""
    if not new_rows:
        return
    existing: list[dict] = []
    if os.path.exists(GRADED_GOLF_CSV):
        with open(GRADED_GOLF_CSV, encoding="utf-8", newline="") as f:
            existing = list(csv.DictReader(f))

    seen = {str(r["event_id"]) for r in existing}
    for r in new_rows:
        eid = str(r["event_id"])
        if eid not in seen:
            existing.append({fld: r[fld] for fld in GOLF_LOG_FIELDS})
            seen.add(eid)

    trimmed = existing[-GOLF_LOG_CAP:]
    os.makedirs(os.path.dirname(GRADED_GOLF_CSV), exist_ok=True)
    with open(GRADED_GOLF_CSV, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=GOLF_LOG_FIELDS)
        w.writeheader()
        w.writerows(trimmed)

ESPN_ENDPOINTS = {
    "cbb": ("https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/scoreboard", {"groups": "50", "limit": 500}),
    "cfb": ("https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard", {"groups": "80", "limit": 500}),
    "nfl": ("https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard", {}),
    "nba": ("https://site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard", {}),
}

LATEST_PATHS = {
    "cbb": os.path.join(REPO_ROOT, "docs", "data", "latest.json"),
    "cfb": os.path.join(REPO_ROOT, "docs", "data", "cfb", "latest.json"),
    "nfl": os.path.join(REPO_ROOT, "docs", "data", "nfl", "latest.json"),
    "nba": os.path.join(REPO_ROOT, "docs", "data", "nba", "latest.json"),
    "mlb": os.path.join(REPO_ROOT, "docs", "data", "mlb", "latest.json"),
    "golf": os.path.join(REPO_ROOT, "docs", "data", "golf", "latest.json"),
    "tennis": os.path.join(REPO_ROOT, "docs", "data", "tennis", "latest.json"),
}

NFL_ABBR_TO_NAME = {
    "ARI": "Arizona", "ATL": "Atlanta", "BAL": "Baltimore", "BUF": "Buffalo",
    "CAR": "Carolina", "CHI": "Chicago", "CIN": "Cincinnati", "CLE": "Cleveland",
    "DAL": "Dallas", "DEN": "Denver", "DET": "Detroit", "GB": "Green Bay",
    "HOU": "Houston", "IND": "Indianapolis", "JAX": "Jacksonville", "JAC": "Jacksonville",
    "KC": "Kansas City", "LA": "LA Rams", "LAR": "LA Rams", "LAC": "LA Chargers",
    "LV": "Las Vegas", "MIA": "Miami", "MIN": "Minnesota", "NE": "New England",
    "NO": "New Orleans", "NYG": "NY Giants", "NYJ": "NY Jets", "PHI": "Philadelphia",
    "PIT": "Pittsburgh", "SEA": "Seattle", "SF": "San Francisco", "TB": "Tampa Bay",
    "TEN": "Tennessee", "WAS": "Washington", "WSH": "Washington",
}


def _empty_golf_totals():
    return {
        "events": 0,
        "ev_plays": {"w": 0, "l": 0, "units": 0.0, "expected_wins": 0.0},
        "ev_10_plus": {"w": 0, "l": 0, "units": 0.0, "expected_wins": 0.0},
        "card_plays": {"w": 0, "l": 0, "units": 0.0, "expected_wins": 0.0},
        "top_10_winner": 0,
        "top_20_winner": 0,
        "winner_ranks": [],
    }


def _empty_tennis_totals():
    return {
        "all_ev": {"w": 0, "l": 0, "units": 0.0},
        "ev_2_5": {"w": 0, "l": 0, "units": 0.0},
        "ev_5_0": {"w": 0, "l": 0, "units": 0.0},
    }


def _empty_spread_buckets():
    return {
        "all": {"w": 0, "l": 0, "p": 0},
        "edge_1": {"w": 0, "l": 0, "p": 0},
        "edge_2": {"w": 0, "l": 0, "p": 0},
        "edge_3": {"w": 0, "l": 0, "p": 0},
    }


def _empty_record():
    return {
        "updated_at": "",
        "totals": {
            "cbb": _empty_spread_buckets(),
            "cfb": _empty_spread_buckets(),
            "nfl": _empty_spread_buckets(),
            "nba": _empty_spread_buckets(),
            "mlb": {
                "all_official": {"w": 0, "l": 0, "units": 0.0},
                "ev_2_5": {"w": 0, "l": 0, "units": 0.0},
            },
            "golf": _empty_golf_totals(),
            "tennis": _empty_tennis_totals(),
        },
        "pending": {"cbb": {}, "cfb": {}, "nfl": {}, "nba": {}, "mlb": {}, "golf": {}, "tennis": {}},
    }


def _load_record():
    if os.path.exists(RECORD_JSON):
        with open(RECORD_JSON, encoding="utf-8") as f:
            rec = json.load(f)
        rec.setdefault("totals", {}).setdefault("golf", _empty_golf_totals())
        rec.setdefault("pending", {}).setdefault("golf", {})
        rec.setdefault("totals", {}).setdefault("nba", _empty_spread_buckets())
        rec.setdefault("pending", {}).setdefault("nba", {})
        rec.setdefault("totals", {}).setdefault("tennis", _empty_tennis_totals())
        rec.setdefault("pending", {}).setdefault("tennis", {})
        return rec
    return _empty_record()


def _parse_short_date(short_str: str, ref_dt: datetime) -> str:
    s = str(short_str or "").strip()
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        pass
    for yr in (ref_dt.year - 1, ref_dt.year, ref_dt.year + 1):
        try:
            d = datetime.strptime(f"{s} {yr}", "%b %d %Y").date()
            if abs((d - ref_dt.date()).days) <= 180:
                return d.strftime("%Y-%m-%d")
        except ValueError:
            pass
    return ref_dt.strftime("%Y-%m-%d")


def _norm_key(s: str) -> str:
    import unicodedata
    s = unicodedata.normalize("NFKD", str(s))
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return "".join(ch for ch in s.lower() if ch.isalnum())


TEAM_ALIAS_GROUPS = [
    {"texasamcommerce", "easttexasam", "tamucommerce"},
    {"liu", "longisland", "longislanduniversity"},
    {"iupui", "iuindy", "iuindianapolis"},
    {"louisianamonroe", "ulmonroe", "ulm"},
    {"louisianalafayette", "louisiana", "ullafayette"},
    {"albanyny", "ualbany", "albany"},
    {"loyolail", "loyolachicago"},
    {"ucsb", "ucsantabarbara"},
    {"southernmississippi", "southernmiss"},
    {"sanjosestate", "sjsu"},
    {"collegeofcharleston", "charleston"},
    {"southeasternlouisiana", "selouisiana"},
    {"uscupstate", "southcarolinaupstate"},
    {"samhoustonstate", "samhouston"},
    {"umass", "massachusetts"},
    {"uconn", "connecticut"},
    {"olemiss", "mississippi"},
    {"unc", "northcarolina"},
    {"unlv", "nevadalasvegas"},
    {"usc", "southerncalifornia"},
    {"ucf", "centralflorida"},
    {"vcu", "virginiacommonwealth"},
    {"smu", "southernmethodist"},
    {"tcu", "texaschristian"},
    {"byu", "brighamyoung"},
    {"lsu", "louisianastate"},
    {"utep", "texaselpaso"},
    {"utsa", "texassanantonio"},
    {"uta", "texasarlington", "utarlington"},
    {"utrgv", "texasriograndevalley", "utriograndevalley", "utriogrande"},
    {"nicholls", "nichollsstate"},
    {"fiu", "floridainternational"},
    {"fau", "floridaatlantic"},
    {"uab", "alabamabirmingham"},
    {"uic", "illinoischicago"},
    {"siue", "siuedwardsville"},
    {"umkc", "kansascity"},
    {"unomaha", "omaha"},
    {"tamucc", "texasamcorpuschristi"},
    {"ncstate", "northcarolinastate"},
    {"appstate", "appalachianstate"},
    {"penn", "pennsylvania"},
    {"pitt", "pittsburgh"},
    {"miamifl", "miami"},
    {"miamioh", "miamiohio"},
]


def _team_match_keys(name: str) -> set[str]:
    """Return normalized match keys for a team name, including St./Saint and common D1 aliases."""
    k = _norm_key(name)
    if not k:
        return set()
    keys = {k}
    # Normalize St. <-> Saint (e.g. St. Peter's <-> Saint Peter's, St. John's <-> Saint John's)
    if k.startswith("st") and len(k) > 2:
        keys.add("saint" + k[2:])
    if k.startswith("saint") and len(k) > 5:
        keys.add("st" + k[5:])
    for grp in TEAM_ALIAS_GROUPS:
        if k in grp:
            keys.update(grp)
    return keys


def _names_match(team_name: str, espn_keys: set[str]) -> bool:
    cand_keys = _team_match_keys(team_name)
    if cand_keys & espn_keys:
        return True
    # Only allow prefix match (e.g. "duke" matches "dukebluedevils"), never mid-word ("kansas" in "arkansas")
    for ck in cand_keys:
        if len(ck) >= 4 and any(ek.startswith(ck) or ck.startswith(ek) for ek in espn_keys if len(ek) >= 4):
            return True
    return False


def _fetch_espn_finals(sport: str, date_iso: str) -> list[dict]:
    url, extra = ESPN_ENDPOINTS[sport]
    params = dict(extra)
    params["dates"] = date_iso.replace("-", "")
    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        events = resp.json().get("events", [])
    except Exception:
        return []

    finals = []
    for ev in events:
        comp = ev.get("competitions", [{}])[0]
        if not comp.get("status", {}).get("type", {}).get("completed", False):
            continue
        teams = {c["homeAway"]: c for c in comp.get("competitors", [])}
        if "home" not in teams or "away" not in teams:
            continue
        try:
            hs = float(teams["home"]["score"])
            as_ = float(teams["away"]["score"])
        except (TypeError, ValueError, KeyError):
            continue

        if sport == "nfl":
            ha = NFL_ABBR_TO_NAME.get(teams["home"]["team"].get("abbreviation", "").upper(), "")
            aa = NFL_ABBR_TO_NAME.get(teams["away"]["team"].get("abbreviation", "").upper(), "")
            h_names = {ha, teams["home"]["team"].get("location", ""), teams["home"]["team"].get("displayName", "")}
            a_names = {aa, teams["away"]["team"].get("location", ""), teams["away"]["team"].get("displayName", "")}
        else:
            h_names = {
                teams["home"]["team"].get("location", ""),
                teams["home"]["team"].get("shortDisplayName", ""),
                teams["home"]["team"].get("displayName", ""),
            }
            a_names = {
                teams["away"]["team"].get("location", ""),
                teams["away"]["team"].get("shortDisplayName", ""),
                teams["away"]["team"].get("displayName", ""),
            }
        finals.append({
            "away_keys": {_norm_key(x) for x in a_names if x},
            "home_keys": {_norm_key(x) for x in h_names if x},
            "away_score": as_,
            "home_score": hs,
        })
    return finals


def _grade_spread_sport(record: dict, sport: str, now_pt: datetime) -> tuple[int, int]:
    pending = record["pending"][sport]
    totals = record["totals"][sport]
    today_iso = now_pt.strftime("%Y-%m-%d")

    dates_to_check = sorted({g["game_date"] for g in pending.values() if g["game_date"] <= today_iso})
    finals_by_date = {d: _fetch_espn_finals(sport, d) for d in dates_to_check}

    graded_count = 0
    logged_rows = []
    to_remove = []
    for key, g in list(pending.items()):
        gdate = g["game_date"]
        try:
            if (now_pt.date() - datetime.strptime(gdate, "%Y-%m-%d").date()).days > 7:
                to_remove.append(key)
                continue
        except ValueError:
            pass

        matched = None
        swapped = False
        for f in finals_by_date.get(gdate, []):
            if _names_match(g["away_name"], f["away_keys"]) and _names_match(g["home_name"], f["home_keys"]):
                matched = f
                break
            if _names_match(g["away_name"], f["home_keys"]) and _names_match(g["home_name"], f["away_keys"]):
                matched = f
                swapped = True
                break
        if matched is None:
            continue

        home_sc = matched["away_score"] if swapped else matched["home_score"]
        away_sc = matched["home_score"] if swapped else matched["away_score"]
        margin = home_sc - away_sc
        spread = float(g["spread"])
        pred = float(g["prediction"])
        diff = pred - spread
        abs_edge = abs(diff)

        if abs(diff) < 1e-6:
            to_remove.append(key)
            continue

        if abs(margin - spread) < 1e-6:
            outcome = "p"
        elif (diff > 0) == (margin > spread):
            outcome = "w"
        else:
            outcome = "l"

        totals["all"][outcome] += 1
        if abs_edge >= 1.0:
            totals["edge_1"][outcome] += 1
        if abs_edge >= 2.0:
            totals["edge_2"][outcome] += 1
        if abs_edge >= 3.0:
            totals["edge_3"][outcome] += 1

        logged_rows.append(
            {
                "date": gdate,
                "sport": sport,
                "away_name": g["away_name"],
                "home_name": g["home_name"],
                "neutral": int(g.get("neutral", 0) or 0),
                "spread": round(spread, 2),
                "prediction": round(pred, 2),
                "edge": round(diff, 2),
                "away_score": int(round(away_sc)),
                "home_score": int(round(home_sc)),
                "actual_margin": int(round(margin)),
                "outcome": outcome.upper(),
            }
        )

        to_remove.append(key)
        graded_count += 1

    for k in to_remove:
        pending.pop(k, None)

    _append_spread_log(logged_rows)

    added = 0
    latest_path = LATEST_PATHS[sport]
    if os.path.exists(latest_path):
        with open(latest_path, encoding="utf-8") as f:
            payload = json.load(f)
        for g in payload.get("games", []):
            if g.get("spread") is None or g.get("prediction") is None:
                continue
            if g.get("game_state") == "Final":
                continue
            gdate = _parse_short_date(g.get("date", ""), now_pt)
            if gdate <= today_iso and gdate not in finals_by_date:
                finals_by_date[gdate] = _fetch_espn_finals(sport, gdate)
            key = f"{gdate}|{g['away_name']}|{g['home_name']}"
            rev_key = f"{gdate}|{g['home_name']}|{g['away_name']}"
            if gdate in finals_by_date:
                if any(
                    (_names_match(g["away_name"], f["away_keys"]) and _names_match(g["home_name"], f["home_keys"]))
                    or (_names_match(g["away_name"], f["home_keys"]) and _names_match(g["home_name"], f["away_keys"]))
                    for f in finals_by_date[gdate]
                ):
                    continue
            pending.pop(rev_key, None)
            pending[key] = {
                "game_date": gdate,
                "away_name": g["away_name"],
                "home_name": g["home_name"],
                "neutral": int(g.get("neutral", 0) or 0),
                "spread": float(g["spread"]),
                "prediction": float(g["prediction"]),
            }
            added += 1

    return graded_count, added


def _grade_mlb(record: dict, now_pt: datetime) -> tuple[int, int]:
    pending = record["pending"]["mlb"]
    totals = record["totals"]["mlb"]
    graded_count = 0
    logged_rows = []

    to_remove = []
    for pk_str, g in list(pending.items()):
        try:
            if (now_pt.date() - datetime.strptime(g["game_date"], "%Y-%m-%d").date()).days > 5:
                to_remove.append(pk_str)
                continue
            resp = requests.get(f"https://statsapi.mlb.com/api/v1/schedule?sportId=1&gamePk={pk_str}", timeout=10).json()
            game = resp.get("dates", [{}])[0].get("games", [{}])[0]
            if game.get("status", {}).get("abstractGameState") != "Final":
                continue
            hs = game["teams"]["home"].get("score")
            as_ = game["teams"]["away"].get("score")
            if hs is None or as_ is None or hs == as_:
                to_remove.append(pk_str)
                continue
            home_won = hs > as_
            bet_home = g["best_side"] == g["home_abbr"]
            won = (bet_home and home_won) or ((not bet_home) and (not home_won))
            ml = float(g["best_ml"])
            profit = (ml / 100.0 if ml > 0 else 100.0 / abs(ml)) if won else -1.0

            totals["all_official"]["w" if won else "l"] += 1
            totals["all_official"]["units"] = round(totals["all_official"]["units"] + profit, 2)
            if float(g["best_ev"]) >= 0.025:
                totals["ev_2_5"]["w" if won else "l"] += 1
                totals["ev_2_5"]["units"] = round(totals["ev_2_5"]["units"] + profit, 2)

            logged_rows.append(
                {
                    "date": g["game_date"],
                    "game_pk": pk_str,
                    "away_abbr": g["away_abbr"],
                    "home_abbr": g["home_abbr"],
                    "best_side": g["best_side"],
                    "best_ml": int(g["best_ml"]),
                    "best_ev": round(float(g["best_ev"]), 4),
                    "away_score": int(as_),
                    "home_score": int(hs),
                    "outcome": "W" if won else "L",
                    "units": round(profit, 3),
                }
            )
            to_remove.append(pk_str)
            graded_count += 1
        except Exception:
            continue

    for k in to_remove:
        pending.pop(k, None)

    _append_mlb_log(logged_rows)

    added = 0
    latest_path = LATEST_PATHS["mlb"]
    if os.path.exists(latest_path):
        with open(latest_path, encoding="utf-8") as f:
            payload = json.load(f)
        sdate = payload.get("slate_date", now_pt.strftime("%Y-%m-%d"))
        for g in payload.get("games", []):
            if g.get("lineup_status") != "official" or g.get("best_ml") is None or g.get("game_state") == "Final":
                continue
            pk_str = str(g["game_pk"])
            is_preview = g.get("game_state") == "Preview"
            if is_preview or pk_str not in pending:
                is_new = pk_str not in pending
                pending[pk_str] = {
                    "game_date": sdate,
                    "away_abbr": g["away_abbr"],
                    "home_abbr": g["home_abbr"],
                    "best_side": g["best_side"],
                    "best_ml": int(g["best_ml"]),
                    "best_ev": float(g["best_ev"]),
                }
                if is_new:
                    added += 1

    return graded_count, added


def _fetch_espn_golf_results(event_id: str, year: int) -> tuple[str | None, dict[str, int]]:
    """Look up final winner and full finish-order map {norm_key: order} for a completed PGA event."""
    try:
        resp = requests.get(
            "https://site.api.espn.com/apis/site/v2/sports/golf/pga/scoreboard",
            params={"dates": str(year)},
            timeout=15,
        )
        resp.raise_for_status()
        for ev in resp.json().get("events", []):
            if str(ev.get("id", "")) != str(event_id):
                continue
            status_name = ev.get("status", {}).get("type", {}).get("name", "")
            if status_name != "STATUS_FINAL":
                return None, {}
            comp = (ev.get("competitions") or [{}])[0]
            winner = None
            finishes: dict[str, int] = {}
            for c in comp.get("competitors", []):
                name = c.get("athlete", {}).get("displayName", "")
                order = c.get("order")
                if name and order is not None:
                    finishes[_norm_key(name)] = int(order)
                    if int(order) == 1 and winner is None:
                        winner = name
            return winner, finishes
    except Exception:
        return None, {}
    return None, {}


def _grade_golf(record: dict, now_pt: datetime) -> tuple[int, int]:
    """
    Track and grade PGA Tour +EV outright picks (flat 1u per pick), Expected Wins,
    model winner rank capture, and tournament-level diagnostics in tracking/graded_golf.csv.

    - While state == 'pre', updates pending picks & field probabilities with latest closing odds.
    - Once state == 'in' or 'post', pending snapshot is locked so live odds never overwrite it.
    - Once the tournament finishes ('post'), grades all locked picks, logs 1 summary row to
      tracking/graded_golf.csv, and removes the event from pending.
    """
    pending = record["pending"]["golf"]
    totals = record["totals"]["golf"]

    latest_payload = None
    latest_path = LATEST_PATHS["golf"]
    if os.path.exists(latest_path):
        with open(latest_path, encoding="utf-8") as f:
            latest_payload = json.load(f)

    # 1. Add/update current tournament in pending BEFORE grading
    added = 0
    if latest_payload and latest_payload.get("event_id"):
        eid = str(latest_payload["event_id"])
        ev_state = latest_payload.get("state", "pre")
        players = latest_payload.get("players", [])
        ev_picks = [
            {
                "name": p["name"],
                "norm_name": p["norm_name"],
                "book_odds": int(p["book_odds"]),
                "model_win_prob": float(p["model_win_prob"]),
                "ev_pct": float(p["ev_pct"]),
                "on_card": bool(p.get("on_card", False)),
                "card_stake_pct": p.get("card_stake_pct"),
            }
            for p in players
            if p.get("ev_pct") is not None and float(p["ev_pct"]) > 0 and p.get("book_odds") is not None
        ]
        # Players in latest.json are sorted descending by model_win_prob
        player_ranks = {p["norm_name"]: idx + 1 for idx, p in enumerate(players)}
        player_probs = {
            p["norm_name"]: [
                round(float(p["model_win_prob"]), 5),
                round(float(p["market_devig_prob"]), 5) if p.get("market_devig_prob") is not None else None,
            ]
            for p in players
        }

        existing = pending.get(eid)
        if existing is None and ev_state in ("pre", "in"):
            pending[eid] = {
                "tournament": latest_payload.get("tournament", "PGA Tour Event"),
                "start_date": latest_payload.get("start_date", now_pt.strftime("%Y-%m-%d")),
                "end_date": latest_payload.get("end_date", ""),
                "odds_locked": bool(latest_payload.get("odds_locked", False)),
                "picks": ev_picks,
                "player_ranks": player_ranks,
                "player_probs": player_probs,
            }
            added = len(ev_picks)
        elif existing is not None and not existing.get("odds_locked", False) and ev_state == "pre":
            # Refresh pre-tournament closing odds & +EV picks until Round 1 tees off
            existing["picks"] = ev_picks
            existing["player_ranks"] = player_ranks
            existing["player_probs"] = player_probs
            existing["odds_locked"] = False
            added = len(ev_picks)
        elif existing is not None and ev_state in ("in", "post"):
            existing["odds_locked"] = True
            if "player_probs" not in existing:
                existing["player_probs"] = player_probs

    # 2. Grade any pending tournaments that have finished
    graded_events = 0
    logged_rows = []
    to_remove = []
    for eid, ev in list(pending.items()):
        winner = None
        finishes: dict[str, int] = {}
        if latest_payload and str(latest_payload.get("event_id", "")) == eid:
            if latest_payload.get("state") == "post" and latest_payload.get("winner"):
                winner = latest_payload["winner"]
                for pl in latest_payload.get("players", []):
                    if pl.get("live_order") is not None:
                        finishes[_norm_key(pl["norm_name"])] = int(pl["live_order"])
        if winner is None or not finishes:
            try:
                ev_year = int(str(ev.get("start_date", now_pt.year))[:4])
            except ValueError:
                ev_year = now_pt.year
            espn_winner, espn_finishes = _fetch_espn_golf_results(eid, ev_year)
            if winner is None:
                winner = espn_winner
            if not finishes:
                finishes = espn_finishes

        if not winner:
            # Expire stale ungradeable entries older than 21 days
            try:
                end_str = ev.get("end_date") or ev.get("start_date", "")
                if end_str and (now_pt.date() - datetime.strptime(end_str, "%Y-%m-%d").date()).days > 21:
                    to_remove.append(eid)
            except ValueError:
                pass
            continue

        win_key = _norm_key(winner)
        totals["events"] += 1

        # Track winner's pre-tournament model rank
        player_ranks = ev.get("player_ranks") or {}
        player_probs = ev.get("player_probs") or {}
        matched_rank = None
        for nm, rk in player_ranks.items():
            if _norm_key(nm) == win_key:
                matched_rank = int(rk)
                break
        if matched_rank is not None:
            totals["winner_ranks"].append(matched_rank)
            if matched_rank <= 10:
                totals["top_10_winner"] += 1
            if matched_rank <= 20:
                totals["top_20_winner"] += 1

        # Compute Model vs. FanDuel No-Vig Log-Loss & Market Winner Rank
        win_model_p = None
        win_mkt_p = None
        mkt_ranked = sorted(
            [(nm, vals[1]) for nm, vals in player_probs.items() if vals and vals[1] is not None],
            key=lambda x: -x[1],
        )
        winner_mkt_rank = ""
        for idx, (nm, mp) in enumerate(mkt_ranked, start=1):
            if _norm_key(nm) == win_key:
                winner_mkt_rank = idx
                win_mkt_p = mp
                break
        for nm, vals in player_probs.items():
            if _norm_key(nm) == win_key and vals and vals[0] is not None:
                win_model_p = vals[0]
                break

        model_ll = round(-math.log(max(1e-6, float(win_model_p))), 4) if win_model_p is not None else ""
        mkt_ll = round(-math.log(max(1e-6, float(win_mkt_p))), 4) if win_mkt_p is not None else ""

        # Pairwise disagreement matchups vs. FanDuel No-Vig (where Model and Market disagree on who is better)
        comparable = []
        for nm, vals in player_probs.items():
            nk = _norm_key(nm)
            if vals and vals[0] is not None and vals[1] is not None and nk in finishes:
                comparable.append((float(vals[0]), float(vals[1]), int(finishes[nk])))
        disagree_pairs = 0
        disagree_wins = 0
        n_comp = len(comparable)
        for i in range(n_comp):
            mi, ki, fi = comparable[i]
            for j in range(i + 1, n_comp):
                mj, kj, fj = comparable[j]
                if fi == fj or mi == mj or ki == kj:
                    continue
                if (mi > mj) != (ki > kj):
                    disagree_pairs += 1
                    model_picked_i = mi > mj
                    if (model_picked_i and fi < fj) or ((not model_picked_i) and fj < fi):
                        disagree_wins += 1
        disagree_pct = round(100.0 * disagree_wins / disagree_pairs, 2) if disagree_pairs > 0 else ""

        # Grade every locked +EV outright pick (flat 1u)
        ev_wins = 0
        ev_exp = 0.0
        ev_units = 0.0
        ev_finishes = []
        ev_top10 = 0
        ev_top20 = 0
        picks = ev.get("picks", [])
        for pick in picks:
            pk = _norm_key(pick["norm_name"])
            won = pk == win_key
            am = float(pick["book_odds"])
            profit = (am / 100.0 if am > 0 else 100.0 / abs(am)) if won else -1.0
            prob = float(pick["model_win_prob"])

            ev_wins += 1 if won else 0
            ev_exp += prob
            ev_units += profit
            if pk in finishes:
                fin = finishes[pk]
                ev_finishes.append(fin)
                if fin <= 10:
                    ev_top10 += 1
                if fin <= 20:
                    ev_top20 += 1

            b_all = totals["ev_plays"]
            b_all["w" if won else "l"] += 1
            b_all["units"] = round(b_all["units"] + profit, 2)
            b_all["expected_wins"] = round(b_all["expected_wins"] + prob, 3)

            if float(pick["ev_pct"]) >= 10.0:
                b_10 = totals["ev_10_plus"]
                b_10["w" if won else "l"] += 1
                b_10["units"] = round(b_10["units"] + profit, 2)
                b_10["expected_wins"] = round(b_10["expected_wins"] + prob, 3)

            if pick.get("on_card"):
                b_card = totals.setdefault(
                    "card_plays", {"w": 0, "l": 0, "units": 0.0, "expected_wins": 0.0}
                )
                b_card["w" if won else "l"] += 1
                b_card["units"] = round(b_card["units"] + profit, 2)
                b_card["expected_wins"] = round(b_card["expected_wins"] + prob, 3)

        logged_rows.append(
            {
                "date": ev.get("start_date", ""),
                "event_id": eid,
                "tournament": ev.get("tournament", ""),
                "field_size": len(player_ranks) or len(finishes),
                "winner": winner,
                "winner_model_rank": matched_rank if matched_rank is not None else "",
                "winner_market_rank": winner_mkt_rank,
                "model_ll": model_ll,
                "market_novig_ll": mkt_ll,
                "disagreement_pairs": disagree_pairs,
                "disagreement_h2h_pct": disagree_pct,
                "ev_picks": len(picks),
                "ev_wins": ev_wins,
                "ev_expected_wins": round(ev_exp, 3),
                "ev_units": round(ev_units, 2),
                "ev_avg_finish": round(sum(ev_finishes) / len(ev_finishes), 1) if ev_finishes else "",
                "ev_top10": ev_top10,
                "ev_top20": ev_top20,
            }
        )

        to_remove.append(eid)
        graded_events += 1

    for eid in to_remove:
        pending.pop(eid, None)

    _append_golf_log(logged_rows)

    return graded_events, added


def _fmt_wlp(b: dict) -> str:
    w, l, p = b["w"], b["l"], b["p"]
    decided = w + l
    pct = f"{(w / decided) * 100:.1f}%" if decided > 0 else "—"
    return f"{w}-{l}-{p} ({pct})"


def _write_markdown(record: dict):
    t = record["totals"]
    lines = [
        "# Live Out-of-Sample Performance Record",
        "",
        f"*Last updated: {record['updated_at']}*",
        "",
        "## Spread Models (ATS: Wins–Losses–Pushes)",
        "",
        "| Sport | All Games | Edge ≥ 1.0 | Edge ≥ 2.0 | Edge ≥ 3.0 | Pending |",
        "| :--- | :---: | :---: | :---: | :---: | :---: |",
    ]
    for sp, label in [("cbb", "**CBB**"), ("cfb", "**CFB**"), ("nfl", "**NFL**"), ("nba", "**NBA**")]:
        b = t[sp]
        lines.append(
            f"| {label} | {_fmt_wlp(b['all'])} | {_fmt_wlp(b['edge_1'])} | "
            f"{_fmt_wlp(b['edge_2'])} | {_fmt_wlp(b['edge_3'])} | {len(record['pending'][sp])} |"
        )

    m = t["mlb"]
    def _fmt_mlb(b):
        dec = b["w"] + b["l"]
        pct = f"{(b['w'] / dec) * 100:.1f}%" if dec > 0 else "—"
        return f"{b['w']}-{b['l']} ({pct}, {b['units']:+.2f}u)"

    lines += [
        "",
        "## MLB Moneyline (Official Lineups Only, Flat 1u)",
        "",
        "| Tier | Record & Units | Pending |",
        "| :--- | :---: | :---: |",
        f"| **All Official-Lineup Top Side** | {_fmt_mlb(m['all_official'])} | {len(record['pending']['mlb'])} |",
        f"| **+EV ≥ 2.5% Plays** | {_fmt_mlb(m['ev_2_5'])} | — |",
    ]

    g = t["golf"]
    g_card = g.get("card_plays", {"w": 0, "l": 0, "units": 0.0, "expected_wins": 0.0})
    g_pending_events = record["pending"]["golf"]
    pending_all_picks = sum(len(ev.get("picks", [])) for ev in g_pending_events.values())
    pending_10_picks = sum(
        sum(1 for p in ev.get("picks", []) if float(p.get("ev_pct", 0.0)) >= 10.0)
        for ev in g_pending_events.values()
    )
    pending_card_picks = sum(
        sum(1 for p in ev.get("picks", []) if p.get("on_card"))
        for ev in g_pending_events.values()
    )

    def _fmt_golf_wins(b):
        return f"{b['w']}-{b['l']} ({b['expected_wins']:.2f} exp)"

    def _fmt_golf_units(b):
        bets = b["w"] + b["l"]
        roi = f"{(b['units'] / bets) * 100:+.1f}%" if bets > 0 else "—"
        return f"{b['units']:+.2f}u ({roi})"

    ev_cnt = g["events"]
    t10_str = f"{(g['top_10_winner'] / ev_cnt) * 100:.1f}%" if ev_cnt > 0 else "—"
    t20_str = f"{(g['top_20_winner'] / ev_cnt) * 100:.1f}%" if ev_cnt > 0 else "—"
    ranks = sorted(g.get("winner_ranks", []))
    if ranks:
        mid = len(ranks) // 2
        med_rk = ranks[mid] if len(ranks) % 2 == 1 else (ranks[mid - 1] + ranks[mid]) / 2.0
        med_str = f"{med_rk:.1f}"
    else:
        med_str = "—"

    lines += [
        "",
        "## PGA Tour Golf Outrights (+EV Plays, Flat 1u)",
        "",
        "| Tier | Actual Wins (Expected) | Units (ROI) | Pending Picks |",
        "| :--- | :---: | :---: | :---: |",
        f"| **Weekly Card (Guarded Top-6)** | {_fmt_golf_wins(g_card)} | {_fmt_golf_units(g_card)} | {pending_card_picks} |",
        f"| **Strong +EV Plays (≥ 10%)** | {_fmt_golf_wins(g['ev_10_plus'])} | {_fmt_golf_units(g['ev_10_plus'])} | {pending_10_picks} |",
        f"| **All +EV Plays (> 0%)** | {_fmt_golf_wins(g['ev_plays'])} | {_fmt_golf_units(g['ev_plays'])} | {pending_all_picks} ({len(g_pending_events)} event{'s' if len(g_pending_events) != 1 else ''}) |",
        "",
        f"*Tournaments Graded: {ev_cnt} · Top-10 Winner Capture: {t10_str} · Top-20 Winner Capture: {t20_str} · Median Winner Rank: {med_str}*",
    ]

    tn = t.get("tennis", _empty_tennis_totals())
    tn_pend = len(record["pending"].get("tennis", {}))

    def _fmt_tennis(b):
        dec = b["w"] + b["l"]
        pct = f"{(b['w'] / dec) * 100:.1f}%" if dec > 0 else "—"
        roi = f", {(b['units'] / dec) * 100:+.1f}% ROI" if dec > 0 else ""
        return f"{b['w']}-{b['l']} ({pct}, {b['units']:+.2f}u{roi})"

    lines += [
        "",
        "## ATP & WTA Tennis Moneyline (Pinnacle +EV Picks, Flat 1u)",
        "",
        "| Tier | Record & Units | Pending |",
        "| :--- | :---: | :---: |",
        f"| **All +EV Picks (> 0%)** | {_fmt_tennis(tn['all_ev'])} | {tn_pend} |",
        f"| **+EV ≥ 2.5% Picks** | {_fmt_tennis(tn['ev_2_5'])} | — |",
        f"| **+EV ≥ 5.0% Picks** | {_fmt_tennis(tn['ev_5_0'])} | — |",
        "",
    ]
    with open(RECORD_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))


def _append_tennis_log(new_rows: list[dict]) -> None:
    if not new_rows:
        return
    existing: list[dict] = []
    if os.path.exists(GRADED_TENNIS_CSV):
        with open(GRADED_TENNIS_CSV, encoding="utf-8", newline="") as f:
            existing = list(csv.DictReader(f))
    seen = {str(r["match_id"]) for r in existing}
    for r in new_rows:
        mid = str(r["match_id"])
        if mid not in seen:
            existing.append({fld: r[fld] for fld in TENNIS_LOG_FIELDS})
            seen.add(mid)
    existing = existing[-TENNIS_LOG_CAP:]
    os.makedirs(os.path.dirname(GRADED_TENNIS_CSV), exist_ok=True)
    with open(GRADED_TENNIS_CSV, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=TENNIS_LOG_FIELDS)
        w.writeheader()
        w.writerows(existing)


def _fetch_espn_tennis_finals() -> dict[str, dict]:
    """Fetch completed ATP & WTA singles match winners and scores from ESPN's active scoreboards."""
    out: dict[str, dict] = {}
    for tour in ("atp", "wta"):
        url = f"https://site.api.espn.com/apis/site/v2/sports/tennis/{tour}/scoreboard"
        try:
            resp = requests.get(url, timeout=15)
            resp.raise_for_status()
            events = resp.json().get("events") or []
        except Exception:
            continue
        for ev in events:
            for grp in ev.get("groupings") or []:
                for comp in grp.get("competitions") or []:
                    cid = str(comp.get("id") or "")
                    comps = comp.get("competitors") or []
                    if not cid or len(comps) != 2:
                        continue
                    st = (comp.get("status") or {}).get("type") or {}
                    if (st.get("state") or "").lower() != "post":
                        continue
                    desc = (st.get("shortDetail") or st.get("description") or "").lower()
                    if "walkover" in desc or "w/o" in desc:
                        out[f"{tour}_{cid}"] = {"void": True}
                        continue
                    w_side = "A" if comps[0].get("winner") else ("B" if comps[1].get("winner") else None)
                    if not w_side:
                        continue
                    ls0 = comps[0].get("linescores") or []
                    ls1 = comps[1].get("linescores") or []
                    sets = [f"{int(a['value'])}-{int(b['value'])}" for a, b in zip(ls0, ls1) if a.get("value") is not None and b.get("value") is not None]
                    out[f"{tour}_{cid}"] = {"void": False, "winner_side": w_side, "score": ", ".join(sets)}
    return out


def _load_graded_tennis_ids() -> set[str]:
    if not os.path.exists(GRADED_TENNIS_CSV):
        return set()
    try:
        with open(GRADED_TENNIS_CSV, encoding="utf-8", newline="") as f:
            return {str(r["match_id"]) for r in csv.DictReader(f) if r.get("match_id")}
    except Exception:
        return set()


def _grade_tennis(record: dict, now_pt: datetime) -> tuple[int, int]:
    """Grade finished Tennis +EV Pinnacle picks (flat 1u) and enqueue new Preview picks."""
    pending = record["pending"].setdefault("tennis", {})
    totals = record["totals"].setdefault("tennis", _empty_tennis_totals())
    already_graded = _load_graded_tennis_ids()
    graded_count = 0
    logged_rows = []

    if pending:
        finals_map = _fetch_espn_tennis_finals()
        # Also check latest.json in case a match already went Final there
        latest_path = LATEST_PATHS["tennis"]
        if os.path.exists(latest_path):
            try:
                with open(latest_path, encoding="utf-8") as f:
                    for m in json.load(f).get("matches", []):
                        mid = m.get("match_id")
                        if mid and m.get("status") == "Final" and m.get("winner_side") in ("A", "B") and mid not in finals_map:
                            finals_map[mid] = {"void": False, "winner_side": m["winner_side"], "score": m.get("score", "")}
            except Exception:
                pass

        to_remove = []
        for mid, g in list(pending.items()):
            try:
                if str(mid) in already_graded:
                    to_remove.append(mid)
                    continue
                if (now_pt.date() - datetime.strptime(g["match_date"], "%Y-%m-%d").date()).days > 5:
                    to_remove.append(mid)
                    continue
                res = finals_map.get(mid)
                if not res:
                    continue
                if res.get("void"):
                    to_remove.append(mid)
                    continue
                won = g["best_bet_side"] == res["winner_side"]
                ml = float(g["best_ml"])
                profit = (ml / 100.0 if ml > 0 else 100.0 / abs(ml)) if won else -1.0
                ev = float(g["best_ev"])

                for bucket, thresh in (("all_ev", 0.0), ("ev_2_5", 0.025), ("ev_5_0", 0.05)):
                    if ev >= thresh:
                        totals[bucket]["w" if won else "l"] += 1
                        totals[bucket]["units"] = round(totals[bucket]["units"] + profit, 2)

                logged_rows.append(
                    {
                        "date": g["match_date"],
                        "match_id": mid,
                        "tour": g["tour"],
                        "tournament": g["tournament"],
                        "player_a": g["player_a"],
                        "player_b": g["player_b"],
                        "best_bet_player": g["best_bet_player"],
                        "best_ml": int(g["best_ml"]),
                        "best_ev": round(ev, 4),
                        "score": res.get("score", ""),
                        "outcome": "W" if won else "L",
                        "units": round(profit, 3),
                    }
                )
                already_graded.add(str(mid))
                to_remove.append(mid)
                graded_count += 1
            except Exception:
                continue

        for k in to_remove:
            pending.pop(k, None)
        _append_tennis_log(logged_rows)

    added = 0
    latest_path = LATEST_PATHS["tennis"]
    if os.path.exists(latest_path):
        with open(latest_path, encoding="utf-8") as f:
            payload = json.load(f)
        for m in payload.get("matches", []):
            mid = str(m.get("match_id") or "")
            if not mid or mid in already_graded:
                continue
            status = m.get("status")
            is_preview = (status == "Preview") and not m.get("locked")
            has_live_odds = (m.get("ml_a") is not None) and (m.get("ml_b") is not None)
            qualifies = (
                status != "Final"
                and bool(m.get("best_bet_side"))
                and m.get("best_ev") is not None
                and float(m["best_ev"]) > 0
            )
            if not qualifies:
                # If still pre-match with live odds posted and no longer a qualifying pick
                # (e.g., odds shifted away or uncertainty rose), drop the stale pending pick.
                if is_preview and has_live_odds and mid in pending:
                    pending.pop(mid, None)
                continue
            pick_ml = m["ml_a"] if m["best_bet_side"] == "A" else m["ml_b"]
            if pick_ml is None:
                continue
            is_new = mid not in pending
            if is_new or is_preview:
                pending[mid] = {
                    "match_date": m.get("match_date", now_pt.strftime("%Y-%m-%d")),
                    "tour": m.get("tour", ""),
                    "tournament": m.get("tournament", ""),
                    "player_a": m.get("player_a", ""),
                    "player_b": m.get("player_b", ""),
                    "best_bet_side": m["best_bet_side"],
                    "best_bet_player": m["best_bet_player"],
                    "best_ml": int(pick_ml),
                    "best_ev": float(m["best_ev"]),
                }
                if is_new:
                    added += 1

    return graded_count, added


def main():
    parser = argparse.ArgumentParser(description="Update running W-L-P record for a sport.")
    parser.add_argument("--sport", required=True, choices=["cbb", "cfb", "nfl", "nba", "mlb", "golf", "tennis"])
    args = parser.parse_args()

    os.makedirs(os.path.dirname(RECORD_JSON), exist_ok=True)
    record = _load_record()
    now_pt = datetime.now(PACIFIC_TZ)

    if args.sport == "mlb":
        graded, added = _grade_mlb(record, now_pt)
    elif args.sport == "golf":
        graded, added = _grade_golf(record, now_pt)
    elif args.sport == "tennis":
        graded, added = _grade_tennis(record, now_pt)
    else:
        graded, added = _grade_spread_sport(record, args.sport, now_pt)

    record["updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
    with open(RECORD_JSON, "w", encoding="utf-8") as f:
        json.dump(record, f, indent=2)
    _write_markdown(record)

    unit_lbl = "tournaments" if args.sport == "golf" else ("matches" if args.sport == "tennis" else "games")
    print(
        f"[{args.sport.upper()}] Graded {graded} finished {unit_lbl} | "
        f"Tracking {len(record['pending'][args.sport])} pending {unit_lbl}."
    )


if __name__ == "__main__":
    main()
