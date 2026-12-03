"""
Lightweight hourly live-score & pick-grading refresher for CBB, CFB, and NFL.

Designed to run hourly during game windows (e.g., 10:35 AM – 10:35 PM PT) without
re-running ML models or overwriting pre-game spreads/predictions:
  1. Fetches live/final scores from ESPN's public scoreboard JSON API (3 sports).
  2. Patches `game_state`, `status_detail`, `away_score`, `home_score`, and
     `pick_result` ("W"/"L"/"P" when Final) in-place in each sport's latest.json.
  3. Grades newly-finished games in tracking/record.json & tracking/RECORD.md.
  4. Only writes files when actual score/status/record changes occurred.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime
from zoneinfo import ZoneInfo

import requests

# Reuse matching helpers and grading logic from update_record.py
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from update_record import (  # noqa: E402
    ESPN_ENDPOINTS,
    LATEST_PATHS,
    NFL_ABBR_TO_NAME,
    PACIFIC_TZ,
    RECORD_JSON,
    _grade_spread_sport,
    _load_record,
    _names_match,
    _norm_key,
    _parse_short_date,
    _write_markdown,
)

SPREAD_SPORTS = ("cbb", "cfb", "nfl", "nba")


def _fetch_espn_scoreboard(sport: str, date_iso: str) -> list[dict]:
    """Fetch all games (pre/in/post) with scores and status for a given sport and date."""
    url, extra = ESPN_ENDPOINTS[sport]
    params = dict(extra)
    params["dates"] = date_iso.replace("-", "")
    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        events = resp.json().get("events", [])
    except Exception:
        return []

    out = []
    for ev in events:
        comp = (ev.get("competitions") or [{}])[0]
        st_type = comp.get("status", {}).get("type", {})
        raw_state = st_type.get("state", "pre")  # "pre", "in", "post"
        if raw_state == "post" or st_type.get("completed", False):
            game_state = "Final"
        elif raw_state == "in":
            game_state = "Live"
        else:
            game_state = "Preview"

        status_detail = st_type.get("shortDetail") or st_type.get("description") or game_state
        teams = {c.get("homeAway"): c for c in comp.get("competitors", [])}
        if "home" not in teams or "away" not in teams:
            continue

        def _parse_score(val):
            try:
                return int(float(val))
            except (TypeError, ValueError):
                return None

        away_score = _parse_score(teams["away"].get("score")) if game_state != "Preview" else None
        home_score = _parse_score(teams["home"].get("score")) if game_state != "Preview" else None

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

        raw_dt = ev.get("date")
        start_time_utc = None
        start_time_pt = None
        if raw_dt:
            try:
                dt_utc = datetime.fromisoformat(str(raw_dt).replace("Z", "+00:00"))
                start_time_utc = dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
                start_time_pt = dt_utc.astimezone(PACIFIC_TZ).strftime("%-I:%M %p PT")
            except ValueError:
                pass

        out.append(
            {
                "away_keys": {_norm_key(x) for x in a_names if x},
                "home_keys": {_norm_key(x) for x in h_names if x},
                "game_state": game_state,
                "status_detail": status_detail,
                "away_score": away_score,
                "home_score": home_score,
                "start_time_utc": start_time_utc,
                "start_time_pt": start_time_pt,
            }
        )
    return out


def _compute_pick_result(g: dict, away_score: int | None, home_score: int | None) -> str | None:
    if away_score is None or home_score is None:
        return None
    if g.get("spread") is None or g.get("prediction") is None:
        return None
    spread = float(g["spread"])
    pred = float(g["prediction"])
    diff = pred - spread
    if abs(diff) < 1e-6:
        return None
    margin = float(home_score - away_score)
    if abs(margin - spread) < 1e-6:
        return "P"
    return "W" if (diff > 0) == (margin > spread) else "L"


def _refresh_sport_json(sport: str, now_pt: datetime) -> int:
    """Patch live/final scores and start times in-place for a sport's latest.json. Returns number of games updated."""
    latest_path = LATEST_PATHS[sport]
    if not os.path.exists(latest_path):
        return 0

    with open(latest_path, encoding="utf-8") as f:
        payload = json.load(f)

    games = payload.get("games") or []
    if not games:
        return 0

    today_iso = now_pt.strftime("%Y-%m-%d")
    game_dates = []
    for g in games:
        gdate = _parse_short_date(g.get("date", ""), now_pt) if g.get("date") else payload.get("slate_date", today_iso)
        if gdate <= today_iso or not g.get("start_time_utc"):
            game_dates.append(gdate)

    dates_to_fetch = sorted(set(game_dates))
    if not dates_to_fetch:
        return 0

    board_by_date = {d: _fetch_espn_scoreboard(sport, d) for d in dates_to_fetch}

    changed = 0
    for g in games:
        gdate = _parse_short_date(g.get("date", ""), now_pt) if g.get("date") else payload.get("slate_date", today_iso)
        if gdate not in board_by_date:
            continue

        matched = None
        for row in board_by_date[gdate]:
            if _names_match(g.get("away_name", ""), row["away_keys"]) and _names_match(g.get("home_name", ""), row["home_keys"]):
                matched = row
                break
        if matched is None:
            continue

        new_fields = {
            "game_state": matched["game_state"],
            "status_detail": matched["status_detail"],
            "away_score": matched["away_score"],
            "home_score": matched["home_score"],
            "pick_result": (
                _compute_pick_result(g, matched["away_score"], matched["home_score"])
                if matched["game_state"] == "Final"
                else None
            ),
        }
        if matched["start_time_utc"]:
            new_fields["start_time_utc"] = matched["start_time_utc"]
            new_fields["start_time_pt"] = matched["start_time_pt"]

        if any(g.get(k) != v for k, v in new_fields.items()):
            g.update(new_fields)
            changed += 1

    if changed > 0:
        payload["scores_updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(latest_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)

    return changed


def main() -> None:
    now_pt = datetime.now(PACIFIC_TZ)
    total_score_updates = 0
    for sport in SPREAD_SPORTS:
        n_upd = _refresh_sport_json(sport, now_pt)
        total_score_updates += n_upd
        print(f"[{sport.upper()}] Updated live/final scores for {n_upd} games.")

    # Grade any newly-finished games into tracking/record.json & tracking/RECORD.md
    record = _load_record()
    total_graded = 0
    for sport in SPREAD_SPORTS:
        graded, _ = _grade_spread_sport(record, sport, now_pt)
        total_graded += graded
        if graded > 0:
            print(f"[{sport.upper()}] Graded {graded} newly-finished picks in ledger.")

    if total_graded > 0:
        record["updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(RECORD_JSON, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2)
        _write_markdown(record)

    print(f"Done: {total_score_updates} score updates, {total_graded} picks graded.")


if __name__ == "__main__":
    main()
