"""
Weekly PGA Tour Outright Runner & GitHub Pages JSON Exporter.

Uses docs/data/golf/latest.json as a lightweight tournament state machine so
GitHub Actions can run Tue/Wed/Thu mornings (plus manual dispatch) while:
  1. While tournament state == 'pre' (before Round 1 tee-off):
     - Runs the full multi-tour model (PGA + DPWT + KFT), refreshes live FanDuel
       outright odds from pgatour.com, and updates EV % / Quarter-Kelly %.
  2. Once tournament state == 'in' (Live) or 'post' (Final):
     - Locks pre-tournament predictions & closing pre-tournament odds so live
       in-play odds never overwrite pre-tournament edges.
     - Updates live leaderboard order/scores and final winner cleanly.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

from data_sources import (
    fetch_espn_current_pga_event,
    fetch_pgatour_live_odds,
    fetch_pgatour_sg_splits,
    load_historical_events,
    normalize_event_name,
)
from model import build_rating_state, get_venue_turf, project_tournament_field

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LATEST_JSON = os.path.join(REPO_ROOT, "docs", "data", "golf", "latest.json")


def load_existing_payload(path: str) -> dict | None:
    if not os.path.exists(path):
        return None
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def save_payload(path: str, payload: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
        f.write("\n")


def run_weekly_sync(force_remodel: bool = False, use_cache: bool = True) -> dict:
    now_pt = datetime.now(PACIFIC_TZ)
    updated_str = now_pt.strftime("%Y-%m-%d %I:%M %p %Z")

    espn_ev = fetch_espn_current_pga_event()
    if not espn_ev:
        raise RuntimeError("No active or upcoming PGA Tour event returned by ESPN API.")

    event_id = espn_ev["espn_event_id"]
    state = espn_ev["state"]  # "pre", "in", "post"
    existing = load_existing_payload(LATEST_JSON)

    # If the same tournament is already Live or Final and we have locked pre-tournament predictions,
    # preserve pre-tournament win probs & closing odds while updating live/final scores!
    if (
        not force_remodel
        and existing
        and existing.get("event_id") == event_id
        and state in ("in", "post")
        and existing.get("players")
    ):
        live_by_norm = {p["norm_name"]: p for p in espn_ev.get("field", [])}
        for pl in existing["players"]:
            live = live_by_norm.get(pl["norm_name"])
            if live:
                pl["live_order"] = live.get("order")
                pl["live_score"] = live.get("score")
                pl["live_status"] = live.get("status")
                pl["live_pos"] = live.get("pos")
        existing["state"] = state
        existing["status_detail"] = espn_ev["status_detail"]
        existing["winner"] = espn_ev.get("winner")
        existing["odds_locked"] = True
        existing["updated_at"] = updated_str
        save_payload(LATEST_JSON, existing)
        print(
            f"[LOCKED] {existing['tournament']} ({state}) — preserved pre-tournament predictions "
            f"& updated live/final standings -> {LATEST_JSON}"
        )
        return existing

    # Pre-tournament (or first time seeing this event): run full model + live odds
    print(f"[MODEL] Building multi-tour ratings for {espn_ev['name']} ({state})...")
    hist_events = load_historical_events(use_cache=use_cache)
    rating_state = build_rating_state(hist_events)

    pga_odds = fetch_pgatour_live_odds()
    sg_splits = fetch_pgatour_sg_splits()

    field = espn_ev.get("field") or [
        {"name": v["name"], "norm_name": k}
        for k, v in pga_odds.get("odds_by_norm_name", {}).items()
    ]

    event_key = normalize_event_name(espn_ev["name"])
    event_year = int(espn_ev["date"][:4]) if espn_ev.get("date") else now_pt.year

    projections, hold_pct = project_tournament_field(
        field_players=field,
        state=rating_state,
        odds_by_norm_name=pga_odds.get("odds_by_norm_name", {}),
        sg_splits=sg_splits,
        event_key=event_key,
        event_year=event_year,
    )

    # Preserve opening pre-tournament odds across Mon-Thu runs for the same event
    prev_by_norm: dict[str, dict] = {}
    if existing and existing.get("event_id") == event_id:
        prev_by_norm = {p["norm_name"]: p for p in existing.get("players", [])}

    for p in projections:
        cur_odds = p.get("book_odds")
        prev = prev_by_norm.get(p["norm_name"], {})
        open_odds = prev.get("open_book_odds")
        if open_odds is None:
            open_odds = prev.get("book_odds")
        if open_odds is None:
            open_odds = cur_odds
        p["open_book_odds"] = open_odds
        p["odds_move"] = (
            int(cur_odds) - int(open_odds)
            if cur_odds is not None and open_odds is not None
            else None
        )

    # Summary KPIs for frontend header
    ev_plays = [p for p in projections if p["ev_pct"] is not None and p["ev_pct"] > 0]
    top_ev = max(ev_plays, key=lambda x: x["ev_pct"]) if ev_plays else None

    payload = {
        "event_id": event_id,
        "tournament": espn_ev["name"],
        "start_date": espn_ev["date"],
        "end_date": espn_ev["end_date"],
        "state": state,
        "status_detail": espn_ev["status_detail"],
        "winner": espn_ev.get("winner"),
        "odds_book": pga_odds.get("book", "FanDuel"),
        "market_hold_pct": hold_pct,
        "odds_locked": state in ("in", "post"),
        "updated_at": updated_str,
        "model_meta": {
            "model_version": "v2",
            "turf": get_venue_turf(event_key),
            "historical_events": len(hist_events),
            "tour_offsets": {
                "dpwt_vs_pga": round(rating_state.tour_offsets.get("eur", -0.65), 3),
                "kft_vs_pga": round(rating_state.tour_offsets.get("ntw", -0.60), 3),
            },
            "field_size": len(projections),
            "positive_ev_count": len(ev_plays),
            "top_ev_player": top_ev["name"] if top_ev else None,
            "top_ev_pct": top_ev["ev_pct"] if top_ev else None,
        },
        "players": projections,
    }

    save_payload(LATEST_JSON, payload)
    print(
        f"[PUBLISHED] {payload['tournament']} ({len(projections)} players, "
        f"{len(ev_plays)} +EV outrights, {payload['odds_book']} hold {hold_pct:.1f}%) -> {LATEST_JSON}"
    )
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Weekly PGA Tour outright runner")
    parser.add_argument("--force", action="store_true", help="Force re-running model even if tournament is Live/Final")
    parser.add_argument("--no-cache", action="store_true", help="Disable local ESPN season cache")
    args = parser.parse_args()
    run_weekly_sync(force_remodel=args.force, use_cache=not args.no_cache)


if __name__ == "__main__":
    main()
