"""
Lightweight running W-L-P performance tracker (zero per-game archive bloat).

Stores ONLY:
  - tracking/record.json : cumulative W-L-P totals + currently ungraded pending games
                           (games are immediately removed from `pending` once graded)
  - tracking/RECORD.md   : clean GitHub-readable scoreboard table
"""

import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RECORD_JSON = os.path.join(REPO_ROOT, "tracking", "record.json")
RECORD_MD = os.path.join(REPO_ROOT, "tracking", "RECORD.md")

ESPN_ENDPOINTS = {
    "cbb": ("https://site.api.espn.com/apis/site/v2/sports/basketball/mens-college-basketball/scoreboard", {"groups": "50", "limit": 500}),
    "cfb": ("https://site.api.espn.com/apis/site/v2/sports/football/college-football/scoreboard", {"groups": "80", "limit": 500}),
    "nfl": ("https://site.api.espn.com/apis/site/v2/sports/football/nfl/scoreboard", {}),
}

LATEST_PATHS = {
    "cbb": os.path.join(REPO_ROOT, "docs", "data", "latest.json"),
    "cfb": os.path.join(REPO_ROOT, "docs", "data", "cfb", "latest.json"),
    "nfl": os.path.join(REPO_ROOT, "docs", "data", "nfl", "latest.json"),
    "mlb": os.path.join(REPO_ROOT, "docs", "data", "mlb", "latest.json"),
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


def _empty_record():
    def _buckets():
        return {
            "all": {"w": 0, "l": 0, "p": 0},
            "edge_1": {"w": 0, "l": 0, "p": 0},
            "edge_2": {"w": 0, "l": 0, "p": 0},
            "edge_3": {"w": 0, "l": 0, "p": 0},
        }
    return {
        "updated_at": "",
        "totals": {
            "cbb": _buckets(),
            "cfb": _buckets(),
            "nfl": _buckets(),
            "mlb": {
                "all_official": {"w": 0, "l": 0, "units": 0.0},
                "ev_2_5": {"w": 0, "l": 0, "units": 0.0},
            },
        },
        "pending": {"cbb": {}, "cfb": {}, "nfl": {}, "mlb": {}},
    }


def _load_record():
    if os.path.exists(RECORD_JSON):
        with open(RECORD_JSON, encoding="utf-8") as f:
            return json.load(f)
    return _empty_record()


def _parse_short_date(short_str: str, ref_dt: datetime) -> str:
    for yr in (ref_dt.year - 1, ref_dt.year, ref_dt.year + 1):
        try:
            d = datetime.strptime(f"{short_str} {yr}", "%b %d %Y").date()
            if abs((d - ref_dt.date()).days) <= 180:
                return d.strftime("%Y-%m-%d")
        except ValueError:
            pass
    return ref_dt.strftime("%Y-%m-%d")


def _norm_key(s: str) -> str:
    return "".join(ch for ch in str(s).lower() if ch.isalnum())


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
    to_remove = []
    for key, g in list(pending.items()):
        gdate = g["game_date"]
        try:
            if (now_pt.date() - datetime.strptime(gdate, "%Y-%m-%d").date()).days > 7:
                to_remove.append(key)
                continue
        except ValueError:
            pass

        ak, hk = _norm_key(g["away_name"]), _norm_key(g["home_name"])
        matched = None
        for f in finals_by_date.get(gdate, []):
            if (ak in f["away_keys"] and hk in f["home_keys"]) or (
                any(ak in x or x in ak for x in f["away_keys"])
                and any(hk in x or x in hk for x in f["home_keys"])
            ):
                matched = f
                break
        if matched is None:
            continue

        margin = matched["home_score"] - matched["away_score"]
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

        to_remove.append(key)
        graded_count += 1

    for k in to_remove:
        pending.pop(k, None)

    added = 0
    latest_path = LATEST_PATHS[sport]
    if os.path.exists(latest_path):
        with open(latest_path, encoding="utf-8") as f:
            payload = json.load(f)
        for g in payload.get("games", []):
            if g.get("spread") is None or g.get("prediction") is None:
                continue
            gdate = _parse_short_date(g.get("date", ""), now_pt)
            key = f"{gdate}|{g['away_name']}|{g['home_name']}"
            if gdate in finals_by_date:
                ak, hk = _norm_key(g["away_name"]), _norm_key(g["home_name"])
                if any(ak in f["away_keys"] and hk in f["home_keys"] for f in finals_by_date[gdate]):
                    continue
            pending[key] = {
                "game_date": gdate,
                "away_name": g["away_name"],
                "home_name": g["home_name"],
                "spread": float(g["spread"]),
                "prediction": float(g["prediction"]),
            }
            added += 1

    return graded_count, added


def _grade_mlb(record: dict, now_pt: datetime) -> tuple[int, int]:
    pending = record["pending"]["mlb"]
    totals = record["totals"]["mlb"]
    graded_count = 0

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
            to_remove.append(pk_str)
            graded_count += 1
        except Exception:
            continue

    for k in to_remove:
        pending.pop(k, None)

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
            if pk_str not in pending:
                pending[pk_str] = {
                    "game_date": sdate,
                    "away_abbr": g["away_abbr"],
                    "home_abbr": g["home_abbr"],
                    "best_side": g["best_side"],
                    "best_ml": int(g["best_ml"]),
                    "best_ev": float(g["best_ev"]),
                }
                added += 1

    return graded_count, added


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
    for sp, label in [("cbb", "**CBB**"), ("cfb", "**CFB**"), ("nfl", "**NFL**")]:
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
        "",
    ]
    with open(RECORD_MD, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))


def main():
    parser = argparse.ArgumentParser(description="Update running W-L-P record for a sport.")
    parser.add_argument("--sport", required=True, choices=["cbb", "cfb", "nfl", "mlb"])
    args = parser.parse_args()

    os.makedirs(os.path.dirname(RECORD_JSON), exist_ok=True)
    record = _load_record()
    now_pt = datetime.now(PACIFIC_TZ)

    if args.sport == "mlb":
        graded, added = _grade_mlb(record, now_pt)
    else:
        graded, added = _grade_spread_sport(record, args.sport, now_pt)

    record["updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
    with open(RECORD_JSON, "w", encoding="utf-8") as f:
        json.dump(record, f, indent=2)
    _write_markdown(record)

    print(
        f"[{args.sport.upper()}] Graded {graded} finished games | "
        f"Tracking {len(record['pending'][args.sport])} pending games."
    )


if __name__ == "__main__":
    main()
