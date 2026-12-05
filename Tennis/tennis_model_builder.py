#!/usr/bin/env python3
"""
Build and serialize production ATP and WTA Tennis EM-BMA Ensemble models.

Usage:
    python tennis_model_builder.py            # Build both ATP & WTA
    python tennis_model_builder.py --refresh  # Force-refresh current-year CSVs
    python tennis_model_builder.py --tour atp # Build ATP only
"""

from __future__ import annotations

import argparse
import os
import pickle
from datetime import datetime
from zoneinfo import ZoneInfo

from data_sources import load_tour_history
from markov import FastMarkov
from model import TennisEnsembleModel, build_feature_table

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))


def build_tour_model(tour: str, markov: FastMarkov, refresh: bool = False) -> str:
    tour = tour.lower()
    print(f"\n[{tour.upper()}] Loading 2015-present main-tour + bridge match history...")
    df = load_tour_history(tour, start_year=2015, include_bridge=True, refresh_current=refresh)
    n_main = int(df["is_main"].sum())
    n_bridge = int((~df["is_main"]).sum())
    print(f"[{tour.upper()}] Loaded {n_main:,} main-tour + {n_bridge:,} bridge matches (latest: {df['tourney_date'].max().date()})")

    feat_df, state = build_feature_table(df, tour, markov, min_season=2019)
    print(f"[{tour.upper()}] Built {len(feat_df):,} main-tour training/validation feature rows.")

    model = TennisEnsembleModel(tour)
    metrics = model.fit(feat_df, state, val_season=2025)
    model.built_at = datetime.now(PACIFIC_TZ).strftime("%Y-%m-%d %I:%M %p %Z")

    print(
        f"[{tour.upper()}] 2025 OOS Validation (n={metrics['val_n']:,}): "
        f"Acc={metrics['val_acc']:.2f}% | LogLoss={metrics['val_logloss']:.4f} | "
        f"Brier={metrics['val_brier']:.4f} | AUC={metrics['val_auc']:.4f} | "
        f"ECE={metrics['val_ece']:.4f} | Weights={metrics['weights']}"
    )

    out_path = os.path.join(SCRIPT_DIR, f"{tour}_model.pickle")
    with open(out_path, "wb") as f:
        pickle.dump(model, f, protocol=pickle.HIGHEST_PROTOCOL)
    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    print(f"[{tour.upper()}] Saved {out_path} ({size_mb:.2f} MB)")
    return out_path


def main() -> None:
    parser = argparse.ArgumentParser(description="Build ATP & WTA Tennis EM-BMA models.")
    parser.add_argument("--tour", choices=["atp", "wta", "both"], default="both")
    parser.add_argument("--refresh", action="store_true", help="Force refresh current-year CSVs.")
    args = parser.parse_args()

    print("Precomputing exact Barnett-Clarke Markov table...")
    markov = FastMarkov()
    tours = ["atp", "wta"] if args.tour == "both" else [args.tour]
    for t in tours:
        build_tour_model(t, markov, refresh=args.refresh)


if __name__ == "__main__":
    main()
