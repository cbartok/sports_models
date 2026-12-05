#!/usr/bin/env python3
"""
Reproducible Expanding-Window Walk-Forward Backtest (2023-2025 OOS) for ATP & WTA.

Usage:
    python run_backtest.py
"""

from __future__ import annotations

import numpy as np
from sklearn.metrics import accuracy_score, brier_score_loss, log_loss, roc_auc_score

from data_sources import load_tour_history
from markov import FastMarkov
from model import (
    ATP_FEATURES,
    WTA_FEATURES,
    TennisEnsembleModel,
    build_feature_table,
    compute_ece,
    fit_em_weights,
)


def backtest_tour(tour: str, markov: FastMarkov) -> None:
    tour = tour.lower()
    cols = ATP_FEATURES if tour == "atp" else WTA_FEATURES
    print(f"\n{'='*78}")
    print(f"  {tour.upper()} EXPANDING-WINDOW WALK-FORWARD BACKTEST (2023-2025 OOS)")
    print(f"{'='*78}")

    df = load_tour_history(tour, start_year=2015, end_year=2025, include_bridge=True)
    feat, _ = build_feature_table(df, tour, markov, min_season=2019)
    clean = feat[~feat["is_ret"]].copy()

    # Fit EM-BMA weights on 2022 validation (trained on 2019-2021)
    tr_w = clean[(clean["season"] >= 2019) & (clean["season"] <= 2021)]
    va_w = clean[clean["season"] == 2022]
    val_preds = []
    for _, m in TennisEnsembleModel._make_base_models():
        m.fit(tr_w[cols], tr_w["y"].values)
        val_preds.append(m.predict_proba(va_w[cols])[:, 1])
    weights = fit_em_weights(val_preds, va_w["y"].values)

    preds_each = [[], [], []]
    ys, surfs, bos, yrs = [], [], [], []
    for yr in (2023, 2024, 2025):
        tr = clean[(clean["season"] >= 2019) & (clean["season"] < yr)]
        te = clean[clean["season"] == yr]
        for i, (_, m) in enumerate(TennisEnsembleModel._make_base_models()):
            m.fit(tr[cols], tr["y"].values)
            preds_each[i].append(m.predict_proba(te[cols])[:, 1])
        ys.append(te["y"].values)
        surfs.append(te["surface"].values)
        bos.append(te["best_of"].values)
        yrs.append(te["season"].values)

    y_all = np.concatenate(ys)
    surf_all = np.concatenate(surfs)
    bo_all = np.concatenate(bos)
    yr_all = np.concatenate(yrs)
    p_ens = sum(w * np.concatenate(p) for w, p in zip(weights, preds_each))

    print(
        f"Overall (n={len(y_all):,}, weights={np.round(weights, 3)}):\n"
        f"  Acc={accuracy_score(y_all, p_ens >= 0.5)*100:.2f}% | "
        f"LogLoss={log_loss(y_all, p_ens):.4f} | Brier={brier_score_loss(y_all, p_ens):.4f} | "
        f"AUC={roc_auc_score(y_all, p_ens):.4f} | ECE={compute_ece(y_all, p_ens):.4f}"
    )

    print("\nBy Surface:")
    for s in ("Hard", "Clay", "Grass"):
        m = surf_all == s
        print(f"  {s:<6} (n={m.sum():4d}): Acc={accuracy_score(y_all[m], p_ens[m]>=0.5)*100:5.2f}% | LogLoss={log_loss(y_all[m], p_ens[m]):.4f}")

    if tour == "atp":
        print("\nBy Format:")
        for b in (3, 5):
            m = bo_all == b
            print(f"  Bo{b}    (n={m.sum():4d}): Acc={accuracy_score(y_all[m], p_ens[m]>=0.5)*100:5.2f}% | LogLoss={log_loss(y_all[m], p_ens[m]):.4f}")

    print("\nBy Year:")
    for yr in (2023, 2024, 2025):
        m = yr_all == yr
        print(f"  {yr}   (n={m.sum():4d}): Acc={accuracy_score(y_all[m], p_ens[m]>=0.5)*100:5.2f}% | LogLoss={log_loss(y_all[m], p_ens[m]):.4f}")


if __name__ == "__main__":
    mk = FastMarkov()
    backtest_tour("atp", mk)
    backtest_tour("wta", mk)
