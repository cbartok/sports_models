"""
Walk-Forward Out-of-Sample Backtest for the Golf Outright Winner Model.

Evaluates strictly chronologically (zero lookahead leakage) across PGA Tour
stroke-play events, reporting Win Log-Loss, Top-10/Top-20 Winner Capture Rate,
Median Winner Rank, and Probability Calibration.
"""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime

import numpy as np

from data_sources import load_historical_events
from model import (
    RatingState,
    estimate_course_adjustments,
    estimate_player_skill,
    exact_win_probs,
    load_prior_sg_profiles,
    measure_tour_offsets,
    update_state_with_event,
)


def run_backtest(eval_years: tuple[int, ...] = (2025, 2026)) -> None:
    now_yr = datetime.now().year
    events = load_historical_events(
        pga_years=list(range(2021, now_yr + 1)),
        dpwt_years=list(range(2024, now_yr + 1)),
        kft_years=list(range(2024, now_yr + 1)),
        use_cache=True,
    )
    offsets = measure_tour_offsets(events)
    prior_sg_map = load_prior_sg_profiles()
    print(
        f"Loaded {len(events)} multi-tour events | "
        f"Empirical Offsets: DPWT {offsets['eur']:+.3f}, KFT {offsets['ntw']:+.3f}"
    )

    state = RatingState(
        tour_offsets=offsets,
        player_rounds=defaultdict(list),
        player_last_tour={},
        pga_anchor=0.0,
        prior_sg_map=prior_sg_map,
    )

    results = {yr: {"ll": [], "naive_ll": [], "ranks": [], "preds": [], "actuals": []} for yr in eval_years}

    for ev in events:
        tour = ev["tour"]
        yr = ev["year"]
        ek = ev.get("event_key", "")
        players = ev["players"]
        n_players = len(players)
        norm_names = [p.get("norm_name") or p["id"] for p in players]

        pre_mus = [
            estimate_player_skill(nm, state, default_tour=tour)[0]
            for nm in norm_names
        ]

        if tour == "pga" and yr in eval_years and n_players >= 30:
            full_players = [i for i, p in enumerate(players) if len(p["rounds"]) == ev["max_rounds"]]
            if full_players:
                min_tot = min(sum(players[i]["rounds"]) for i in full_players)
                winner_idxs = [i for i, p in enumerate(players) if p["order"] == 1]
                if not winner_idxs:
                    winner_idxs = [i for i in full_players if sum(players[i]["rounds"]) == min_tot]
                winner_idx = winner_idxs[0]

                course_adj, _, _ = estimate_course_adjustments(
                    norm_names=norm_names,
                    event_key=ek,
                    event_year=yr,
                    state=state,
                )
                adj_mus = np.asarray(pre_mus, dtype=float) + course_adj
                win_probs = exact_win_probs(adj_mus)
                wp = max(1e-6, float(win_probs[winner_idx]))
                results[yr]["ll"].append(-math.log(wp))
                results[yr]["naive_ll"].append(math.log(n_players))
                results[yr]["ranks"].append(int(np.sum(win_probs > win_probs[winner_idx]) + 1))
                results[yr]["preds"].extend(win_probs.tolist())
                results[yr]["actuals"].extend([1.0 if i == winner_idx else 0.0 for i in range(n_players)])

        update_state_with_event(state, ev, pre_mus)

    print("\n=== STRICT WALK-FORWARD BACKTEST (Zero Lookahead) ===")
    print(f"{'Season':<10} | {'Events':>6} | {'Naive LL':>8} | {'Model LL':>8} | {'Top10%':>7} | {'Top20%':>7} | {'MedRk':>6}")
    print("-" * 70)
    all_preds, all_actuals = [], []
    for yr in eval_years:
        d = results[yr]
        if not d["ll"]:
            continue
        ranks = np.array(d["ranks"])
        print(
            f"{yr:<10} | {len(d['ll']):>6d} | {np.mean(d['naive_ll']):>8.4f} | {np.mean(d['ll']):>8.4f} | "
            f"{100*np.mean(ranks<=10):>6.1f}% | {100*np.mean(ranks<=20):>6.1f}% | {np.median(ranks):>6.1f}"
        )
        all_preds.extend(d["preds"])
        all_actuals.extend(d["actuals"])

    preds = np.array(all_preds)
    actuals = np.array(all_actuals)
    print("\n=== CALIBRATION (Predicted Win % vs Actual Win %) ===")
    bins = [(0.0, 0.0025), (0.0025, 0.005), (0.005, 0.01), (0.01, 0.02), (0.02, 0.05), (0.05, 1.0)]
    print(f"{'Prob Bucket':<14} | {'Count':>6} | {'Avg Pred %':>10} | {'Actual Win %':>12} | {'Wins':>5}")
    print("-" * 58)
    for lo, hi in bins:
        mask = (preds >= lo) & (preds < hi)
        if mask.sum() > 0:
            print(
                f"{100*lo:>5.2f}%–{100*hi:<5.2f}% | {mask.sum():>6d} | {100*preds[mask].mean():>9.2f}% | "
                f"{100*actuals[mask].mean():>11.2f}% | {int(actuals[mask].sum()):>5d}"
            )


if __name__ == "__main__":
    run_backtest()
