#!/usr/bin/env python3
"""
Daily Incremental ATP & WTA Tennis Prediction Runner.

Fetches today's (+ upcoming 2 days) ATP & WTA singles slates from ESPN's public
Tennis API, runs symmetric EM-BMA + Barnett-Clarke Markov predictions, attaches
EV & Quarter-Kelly whenever sportsbook moneylines are available, preserves locked
pregame predictions for Live/Final matches, and publishes docs/data/tennis/latest.json.

Usage:
    python tennis_daily_runner.py
    python tennis_daily_runner.py --date 2026-07-05
    python tennis_daily_runner.py --rebuild
"""

from __future__ import annotations

import argparse
import json
import os
import pickle
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from data_sources import fetch_espn_rankings, fetch_espn_slate
from markov import FastMarkov
from model import TennisEnsembleModel
from odds import calc_ev, calc_kelly_fraction, format_american, power_devig_pair
from tennis_model_builder import build_tour_model

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(SCRIPT_DIR)
OUTPUT_JSON = os.path.join(REPO_ROOT, "docs", "data", "tennis", "latest.json")


def load_or_build_model(tour: str, markov: FastMarkov, rebuild: bool = False) -> TennisEnsembleModel:
    path = os.path.join(SCRIPT_DIR, f"{tour}_model.pickle")
    if rebuild or not os.path.exists(path):
        build_tour_model(tour, markov, refresh=rebuild)
    with open(path, "rb") as f:
        return pickle.load(f)


def load_existing_slate(slate_date: str) -> dict[str, dict[str, Any]]:
    """Load existing locked matches from latest.json if same slate_date."""
    if not os.path.exists(OUTPUT_JSON):
        return {}
    try:
        with open(OUTPUT_JSON, encoding="utf-8") as f:
            data = json.load(f)
        if data.get("slate_date") != slate_date:
            return {}
        return {m["match_id"]: m for m in data.get("matches", []) if "match_id" in m}
    except Exception:
        return {}


MAX_PICK_ML = 250          # Block Hail-Mary longshots (e.g. R1 Slam +800/+1400 dogs)
MIN_PICK_PROB = 0.28       # Pick must have >= 28% model win probability
MIN_PICK_PROB_EDGE = 0.03  # Model must beat Pinnacle devigged prob by >= 3.0%
MIN_PICK_EV = 0.025        # Minimum +2.5% EV vs vigged Pinnacle line
MAX_PICK_RD = 110.0        # Block bets when either player has sparse tour history (high Glicko RD)


def attach_market_metrics(rec: dict[str, Any], ml_a: int | None, ml_b: int | None, provider: str | None) -> None:
    """Compute power-devigged market probabilities, EV, and guardrail-filtered Best Pick."""
    rec["ml_a"] = ml_a
    rec["ml_b"] = ml_b
    rec["ml_a_str"] = format_american(ml_a)
    rec["ml_b_str"] = format_american(ml_b)
    rec["odds_provider"] = provider

    if ml_a is not None and ml_b is not None:
        mkt_a, mkt_b = power_devig_pair(ml_a, ml_b)
        ev_a = calc_ev(rec["win_prob_a"], ml_a)
        ev_b = calc_ev(rec["win_prob_b"], ml_b)
        kelly_a = calc_kelly_fraction(rec["win_prob_a"], ml_a)
        kelly_b = calc_kelly_fraction(rec["win_prob_b"], ml_b)
        edge_a = (rec["win_prob_a"] - mkt_a) if mkt_a is not None else 0.0
        edge_b = (rec["win_prob_b"] - mkt_b) if mkt_b is not None else 0.0
        rec["mkt_prob_a"] = round(mkt_a, 4) if mkt_a is not None else None
        rec["mkt_prob_b"] = round(mkt_b, 4) if mkt_b is not None else None
        rec["ev_a"] = round(ev_a, 4)
        rec["ev_b"] = round(ev_b, 4)
        rec["kelly_a"] = round(kelly_a, 4)
        rec["kelly_b"] = round(kelly_b, 4)

        rd_a = rec.get("rd_a")
        rd_b = rec.get("rd_b")
        high_uncertainty = (rd_a is not None and float(rd_a) > MAX_PICK_RD) or (
            rd_b is not None and float(rd_b) > MAX_PICK_RD
        )

        def _qualifies(ml: int, prob: float, edge: float, ev: float) -> bool:
            return (
                not high_uncertainty
                and ml <= MAX_PICK_ML
                and prob >= MIN_PICK_PROB
                and edge >= MIN_PICK_PROB_EDGE
                and ev >= MIN_PICK_EV
            )

        cand = []
        if _qualifies(ml_a, rec["win_prob_a"], edge_a, ev_a):
            cand.append(("A", rec["player_a"], ev_a, kelly_a))
        if _qualifies(ml_b, rec["win_prob_b"], edge_b, ev_b):
            cand.append(("B", rec["player_b"], ev_b, kelly_b))

        if cand:
            cand.sort(key=lambda x: x[2], reverse=True)
            side, player, ev_val, k_val = cand[0]
            rec["best_bet_side"] = side
            rec["best_bet_player"] = player
            rec["best_ev"] = round(ev_val, 4)
            rec["best_kelly"] = round(k_val, 4)
        else:
            rec["best_bet_side"] = None
            rec["best_bet_player"] = None
            rec["best_ev"] = None
            rec["best_kelly"] = None
    else:
        for k in ("mkt_prob_a", "mkt_prob_b", "ev_a", "ev_b", "kelly_a", "kelly_b",
                  "best_bet_side", "best_bet_player", "best_ev", "best_kelly"):
            rec[k] = None


def run_daily(slate_date: str | None = None, days_ahead: int = 2, rebuild: bool = False) -> dict[str, Any]:
    now_pt = datetime.now(PACIFIC_TZ)
    if slate_date is None:
        slate_date = now_pt.strftime("%Y-%m-%d")

    markov = FastMarkov()
    models = {
        "ATP": load_or_build_model("atp", markov, rebuild=rebuild),
        "WTA": load_or_build_model("wta", markov, rebuild=rebuild),
    }

    # Overlay live Top-150 ESPN rankings onto model state (zero API key)
    if slate_date == now_pt.strftime("%Y-%m-%d"):
        for tour_key in ("ATP", "WTA"):
            ranks = fetch_espn_rankings(tour_key.lower())
            if ranks and models[tour_key].state is not None:
                models[tour_key].state.apply_live_rankings(ranks, slate_date)

    existing = load_existing_slate(slate_date)
    raw_matches = fetch_espn_slate("atp", slate_date=slate_date, days_ahead=days_ahead) + \
                  fetch_espn_slate("wta", slate_date=slate_date, days_ahead=days_ahead)

    output_matches: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    for m in raw_matches:
        mid = m["match_id"]
        seen_ids.add(mid)
        prev = existing.get(mid)

        # Lock pregame predictions & odds once Live or Final (only update status/score/winner)
        if prev and m["status"] in ("Live", "Final"):
            rec = dict(prev)
            rec["status"] = m["status"]
            rec["status_detail"] = m["status_detail"]
            rec["score"] = m["score"]
            rec["winner_side"] = m["winner_side"]
            rec["locked"] = True
            output_matches.append(rec)
            continue

        mdl = models[m["tour"]]
        pred = mdl.predict_match(
            player_a=m["player_a"],
            player_b=m["player_b"],
            surface=m["surface"],
            tourney_name=m["tournament"],
            best_of=m["best_of"],
            match_date=m["match_date"],
            markov=markov,
            indoor=1 if m["indoor"] else 0,
        )

        fav_side = "A" if pred["win_prob_a"] >= 0.5 else "B"
        rec = {
            "match_id": mid,
            "tour": m["tour"],
            "tournament": m["tournament"],
            "surface": m["surface"],
            "indoor": m["indoor"],
            "round": m["round"],
            "best_of": m["best_of"],
            "match_date": m["match_date"],
            "start_time": m["start_time"],
            "status": m["status"],
            "status_detail": m["status_detail"],
            "player_a": m["player_a"],
            "player_b": m["player_b"],
            "score": m["score"],
            "winner_side": m["winner_side"],
            "fav_side": fav_side,
            "fav_player": m["player_a"] if fav_side == "A" else m["player_b"],
            "fav_prob": pred["win_prob_a"] if fav_side == "A" else pred["win_prob_b"],
            "fair_ml_a_str": format_american(pred["fair_ml_a"]),
            "fair_ml_b_str": format_american(pred["fair_ml_b"]),
            "locked": m["status"] in ("Live", "Final"),
            **pred,
        }
        attach_market_metrics(rec, m.get("ml_a"), m.get("ml_b"), m.get("odds_provider"))
        output_matches.append(rec)

    # Preserve any locked Live/Final matches from earlier today that dropped off the scoreboard
    for mid, prev in existing.items():
        if mid not in seen_ids and prev.get("locked"):
            output_matches.append(prev)

    status_rank = {"Live": 0, "Preview": 1, "Final": 2}
    output_matches.sort(
        key=lambda x: (status_rank.get(x["status"], 1), x["tour"], x["start_time"], x["tournament"], x["player_a"])
    )

    payload = {
        "slate_date": slate_date,
        "updated_at": now_pt.strftime("%Y-%m-%d %I:%M %p %Z"),
        "counts": {
            "total": len(output_matches),
            "atp": sum(1 for x in output_matches if x["tour"] == "ATP"),
            "wta": sum(1 for x in output_matches if x["tour"] == "WTA"),
            "with_odds": sum(1 for x in output_matches if x.get("ml_a") is not None),
        },
        "model_meta": {
            "atp": models["ATP"].val_metrics,
            "wta": models["WTA"].val_metrics,
        },
        "matches": output_matches,
    }

    os.makedirs(os.path.dirname(OUTPUT_JSON), exist_ok=True)
    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(
        f"[TENNIS] Wrote {OUTPUT_JSON} | slate={slate_date} | "
        f"ATP={payload['counts']['atp']} WTA={payload['counts']['wta']} "
        f"(with_odds={payload['counts']['with_odds']})"
    )
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Run daily ATP & WTA Tennis predictions.")
    parser.add_argument("--date", default=None, help="Slate start date YYYY-MM-DD (default: today PT)")
    parser.add_argument("--days-ahead", type=int, default=2, help="Lookahead window in days (default: 2)")
    parser.add_argument("--rebuild", action="store_true", help="Force rebuild ATP/WTA models before running")
    args = parser.parse_args()
    run_daily(slate_date=args.date, days_ahead=args.days_ahead, rebuild=args.rebuild)


if __name__ == "__main__":
    main()
