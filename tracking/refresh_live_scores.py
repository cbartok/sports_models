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
import re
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
    _grade_tennis,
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

        espn_spread = None
        if game_state == "Preview":
            for o in comp.get("odds") or []:
                raw_sp = o.get("spread")
                if raw_sp is not None:
                    try:
                        espn_spread = float(raw_sp)
                        break
                    except (TypeError, ValueError):
                        continue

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
                "espn_spread": espn_spread,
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
    """Patch live/final scores, start times, and Preview-only spreads in-place for a sport's latest.json."""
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
        if gdate <= today_iso or not g.get("start_time_utc") or g.get("spread") is None:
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
        swapped = False
        for row in board_by_date[gdate]:
            if _names_match(g.get("away_name", ""), row["away_keys"]) and _names_match(g.get("home_name", ""), row["home_keys"]):
                matched = row
                break
            if _names_match(g.get("away_name", ""), row["home_keys"]) and _names_match(g.get("home_name", ""), row["away_keys"]):
                matched = row
                swapped = True
                break
        if matched is None:
            continue

        away_sc = matched["home_score"] if swapped else matched["away_score"]
        home_sc = matched["away_score"] if swapped else matched["home_score"]

        new_fields = {
            "game_state": matched["game_state"],
            "status_detail": matched["status_detail"],
            "away_score": away_sc,
            "home_score": home_sc,
            "pick_result": (
                _compute_pick_result(g, away_sc, home_sc)
                if matched["game_state"] == "Final"
                else None
            ),
        }
        if matched["start_time_utc"]:
            new_fields["start_time_utc"] = matched["start_time_utc"]
            new_fields["start_time_pt"] = matched["start_time_pt"]

        # Refresh / backfill spreads ONLY while game is still Preview (never alter Live/Final closing lines).
        # ESPN's `spread` is home-team betting line (-fav, +dog); our convention is + = home favored.
        if matched["game_state"] == "Preview" and matched.get("espn_spread") is not None:
            raw_sp = matched["espn_spread"]
            new_spread = round(raw_sp if swapped else -raw_sp, 1)
            if new_spread == 0:
                new_spread = 0.0
            new_fields["spread"] = new_spread
            if g.get("prediction") is not None:
                new_fields["difference"] = round(float(g["prediction"]) - new_spread, 2)

        if any(g.get(k) != v for k, v in new_fields.items()):
            g.update(new_fields)
            changed += 1

    if changed > 0:
        payload["scores_updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(latest_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)

    return changed


TENNIS_LATEST = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "docs", "data", "tennis", "latest.json"
)
GOLF_LATEST = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "docs", "data", "golf", "latest.json"
)


def _format_tennis_score(competitors: list[dict]) -> str:
    if len(competitors) != 2:
        return ""
    ls0 = competitors[0].get("linescores") or []
    ls1 = competitors[1].get("linescores") or []
    sets = []
    for a, b in zip(ls0, ls1):
        va, vb = a.get("value"), b.get("value")
        if va is None or vb is None:
            continue
        tb = a.get("tiebreak") or b.get("tiebreak")
        sets.append(f"{int(va)}-{int(vb)}({int(tb)})" if tb is not None else f"{int(va)}-{int(vb)}")
    return ", ".join(sets)


def _refresh_tennis_json(now_pt: datetime) -> int:
    """Patch live/final set scores, status, and winner in-place in docs/data/tennis/latest.json."""
    if not os.path.exists(TENNIS_LATEST):
        return 0
    with open(TENNIS_LATEST, encoding="utf-8") as f:
        payload = json.load(f)

    matches = payload.get("matches") or []
    if not matches:
        return 0

    live_map: dict[str, dict] = {}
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
                    st_type = (comp.get("status") or {}).get("type") or {}
                    st_state = (st_type.get("state") or "pre").lower()
                    st_desc = st_type.get("shortDetail") or st_type.get("description") or "Scheduled"
                    if st_state == "post":
                        status = "Final"
                    elif st_state == "in":
                        status = "Live"
                    else:
                        status = "Preview"

                    winner_side = None
                    if status == "Final":
                        if comps[0].get("winner"):
                            winner_side = "A"
                        elif comps[1].get("winner"):
                            winner_side = "B"

                    live_map[f"{tour}_{cid}"] = {
                        "status": status,
                        "status_detail": st_desc,
                        "score": _format_tennis_score(comps),
                        "winner_side": winner_side,
                        "locked": status in ("Live", "Final"),
                    }

    changed = 0
    for m in matches:
        upd = live_map.get(m.get("match_id", ""))
        if not upd:
            continue
        # Never unlock an already-locked match
        if m.get("locked"):
            upd["locked"] = True
        if any(m.get(k) != v for k, v in upd.items()):
            m.update(upd)
            changed += 1

    if changed > 0:
        payload["scores_updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(TENNIS_LATEST, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)

    return changed


def _refresh_golf_json(now_pt: datetime) -> int:
    """Patch live leaderboard positions & to-par scores in-place in docs/data/golf/latest.json."""
    if not os.path.exists(GOLF_LATEST):
        return 0
    with open(GOLF_LATEST, encoding="utf-8") as f:
        payload = json.load(f)

    event_id = str(payload.get("event_id") or "")
    players = payload.get("players") or []
    if not event_id or not players:
        return 0

    try:
        resp = requests.get("https://site.api.espn.com/apis/site/v2/sports/golf/pga/scoreboard", timeout=15)
        resp.raise_for_status()
        events = resp.json().get("events") or []
    except Exception:
        return 0

    target_ev = next((ev for ev in events if str(ev.get("id") or "") == event_id), None)
    if not target_ev:
        return 0

    comp = (target_ev.get("competitions") or [{}])[0]
    st_type = (comp.get("status") or {}).get("type") or {}
    raw_state = (st_type.get("state") or "pre").lower()
    st_name = (st_type.get("name") or "").upper()
    detail = st_type.get("shortDetail") or st_type.get("description") or "Scheduled"
    # ESPN sets state="post" and completed=True for "STATUS_PLAY_COMPLETE" between rounds (e.g. Round 2 - Play Complete).
    # Only treat the tournament as Final when ESPN reports STATUS_FINAL (or "final" in detail).
    is_final = (st_name == "STATUS_FINAL") or ("final" in detail.lower())

    if is_final:
        new_state = "post"
    elif raw_state in ("in", "post") or "round" in detail.lower():
        new_state = "in"
    else:
        new_state = "pre"

    def _golf_name_key(raw: str) -> str:
        s = re.sub(r"\b(jr|sr|ii|iii|iv)\b\.?", "", raw.lower())
        return _norm_key(s)

    lb_info: dict[str, tuple[str | None, str | None]] = {}
    if new_state in ("in", "post"):
        try:
            lb_resp = requests.get(
                f"https://site.web.api.espn.com/apis/site/v2/sports/golf/leaderboard?league=pga&event={event_id}",
                timeout=15,
            )
            lb_resp.raise_for_status()
            lb_events = lb_resp.json().get("events") or []
            if lb_events:
                lb_comp = (lb_events[0].get("competitions") or [{}])[0]
                for c in lb_comp.get("competitors") or []:
                    name = (c.get("athlete") or {}).get("displayName") or ""
                    if not name:
                        continue
                    st = c.get("status") or {}
                    st_type = st.get("type") or {}
                    short_det = str(st_type.get("shortDetail") or st.get("displayValue") or "").strip().upper()
                    st_name = str(st_type.get("name") or "").strip().upper()
                    elim_status: str | None = None
                    if short_det in ("CUT", "MC", "WD", "DQ", "MDF"):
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
                    lb_info[_golf_name_key(name)] = (elim_status, pos_disp)
        except Exception:
            pass

    board: dict[str, tuple[int | None, str | None]] = {}
    winner_name = None
    for c in comp.get("competitors") or []:
        name = (c.get("athlete") or {}).get("displayName") or ""
        if not name:
            continue
        order = c.get("order")
        score = c.get("score")
        board[_golf_name_key(name)] = (int(order) if order is not None else None, str(score) if score is not None else None)
        if is_final and order == 1 and winner_name is None:
            winner_name = name

    changed = 0
    top_updates = {
        "state": new_state,
        "status_detail": detail,
        "odds_locked": payload.get("odds_locked", False) or (new_state in ("in", "post")),
        "winner": winner_name if is_final else None,
    }

    for k, v in top_updates.items():
        if payload.get(k) != v:
            payload[k] = v
            changed += 1

    for p in players:
        key = _golf_name_key(p.get("norm_name") or p.get("name") or "")
        if key not in board:
            continue
        order, score = board[key]
        elim_status, pos_disp = lb_info.get(key, (p.get("live_status"), p.get("live_pos")))
        if (
            p.get("live_order") != order
            or p.get("live_score") != score
            or p.get("live_status") != elim_status
            or p.get("live_pos") != pos_disp
        ):
            p["live_order"] = order
            p["live_score"] = score
            p["live_status"] = elim_status
            p["live_pos"] = pos_disp
            changed += 1

    if changed > 0:
        payload["scores_updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(GOLF_LATEST, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)

    return changed


def main() -> None:
    now_pt = datetime.now(PACIFIC_TZ)
    total_score_updates = 0
    for sport in SPREAD_SPORTS:
        n_upd = _refresh_sport_json(sport, now_pt)
        total_score_updates += n_upd
        print(f"[{sport.upper()}] Updated live/final scores for {n_upd} games.")

    n_tennis = _refresh_tennis_json(now_pt)
    total_score_updates += n_tennis
    print(f"[TENNIS] Updated live/final scores for {n_tennis} matches.")

    n_golf = _refresh_golf_json(now_pt)
    total_score_updates += n_golf
    print(f"[GOLF] Updated live leaderboard fields ({n_golf} updates).")

    # Grade any newly-finished games & sync updated Preview spreads into tracking/record.json
    record = _load_record()
    record_before = json.dumps(record, sort_keys=True)
    total_graded = 0
    for sport in SPREAD_SPORTS:
        graded, _ = _grade_spread_sport(record, sport, now_pt)
        total_graded += graded
        if graded > 0:
            print(f"[{sport.upper()}] Graded {graded} newly-finished picks in ledger.")

    graded_tn, _ = _grade_tennis(record, now_pt)
    total_graded += graded_tn
    if graded_tn > 0:
        print(f"[TENNIS] Graded {graded_tn} newly-finished picks in ledger.")

    record_changed = json.dumps(record, sort_keys=True) != record_before
    if total_graded > 0 or record_changed:
        record["updated_at"] = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")
        with open(RECORD_JSON, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2)
        if total_graded > 0:
            _write_markdown(record)

    print(f"Done: {total_score_updates} score/odds updates, {total_graded} picks graded.")


if __name__ == "__main__":
    main()
