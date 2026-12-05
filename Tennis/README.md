# Tennis (ATP & WTA) Quantitative Prediction Pipeline

Zero-API-key quantitative modeling pipeline for **ATP** and **WTA** singles tennis, combining dynamic ratings, exact Barnett–Clarke hierarchical Markov chains, short-term serve-slump ("yips") detection, and an EM-BMA ensemble.

## Architecture

1. **Multi-Tier Bridge Ingestion (`data_sources.py`)**:
   - **ATP**: `Tennismylife/TML-Database` (`2015–present` + `ongoing_tourneys.csv`) + ATP Qualifying & Challenger bridge (`Aneeshers/tennis-sackmann-archive`).
   - **WTA**: `Aneeshers/tennis-sackmann-archive` (`2015–present` main tour + Qualifying/WTA 125/ITF ≥50k bridge).
   - **Live Slate & Scores**: ESPN Public Tennis JSON API (`site.api.espn.com/apis/site/v2/sports/tennis/{atp,wta}/scoreboard`).

2. **Chronological State Engine (`model.py`)**:
   - **Ratings**: Overall Elo, Surface Elo (`Hard`/`Clay`/`Grass`), 4-way Environment Elo (`Hard_O`/`Hard_I`/`Clay`/`Grass`), Overall & Surface Game-Share (MOV) Elo, and Glicko-style inactivity-inflated uncertainty (`RD`).
   - **Dual-Half-Life Opponent- & Court-Speed-Adjusted Serve/Return**: Slow ($\alpha = 0.045$) and fast ($\alpha = 0.140$) EWMA residuals adjusted for opponent strength and rolling historical tournament court speed (`CPI`), plus Dominance Ratio.
   - **Exact Hierarchical Markov Chain (`markov.py`)**: Barnett–Clarke / O'Malley point → game → tiebreak → set → Best-of-3 / Best-of-5 match win probability via a precomputed 2D lookup table.
   - **Tour-Specific Signals**:
     - **ATP**: Indoor vs. Outdoor Elo, Tier-Step-Up (`main10_diff`), rolling 8-match serve volatility, Extreme Yips Flag (`>22%` fast DF/2nd serve).
     - **WTA**: Surface-Transition penalty, fast double-fault per 2nd serve & drift, Extreme Yips Flag (`>22%` fast DF/2nd serve), rolling 8-match serve volatility.

3. **EM-BMA Ensemble**:
   - Stacks `LogisticRegression(C=0.15)`, `HistGradientBoostingClassifier`, and regularized `MLPClassifier` with LogLoss-optimized simplex weights and exact A/B symmetry averaging.

## Walk-Forward Out-of-Sample Benchmarks (2023–2025)

| Tour | OOS Matches | Accuracy | LogLoss | Brier | AUC | ECE |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **ATP** | 8,673 | **67.0%** (`73.7%` Bo5) | **0.5940** | 0.2053 | 0.7410 | 0.005–0.012 |
| **WTA** | 8,003 | **67.7%** (`67.9%` Clay) | **0.5920** | 0.2039 | 0.7459 | 0.010–0.011 |

## Quick Start

```bash
cd Tennis
pip install -r requirements.txt
python tennis_model_builder.py       # Build atp_model.pickle & wta_model.pickle
python tennis_daily_runner.py        # Fetch live slate & write docs/data/tennis/latest.json
python run_backtest.py               # Reproduce 2023-2025 walk-forward OOS benchmarks
```
