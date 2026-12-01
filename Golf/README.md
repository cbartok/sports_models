# PGA Tour Outright Winner & Fair-Odds Model

A zero-API-key quantitative PGA Tour outright winner model built on **multi-tour field-strength-adjusted Strokes Gained**, **dual-half-life exponential form decay**, and **exact 4-round Gaussian win probability integration**.

## Architecture

1. **Multi-Tour Historical Ratings (`Golf/data_sources.py` + `Golf/model.py`):**
   - Pulls completed stroke-play round-by-round leaderboards from ESPN's free public API across the **PGA Tour (`pga`)**, **DP World Tour (`eur`)**, and **Korn Ferry Tour (`ntw`)**.
   - Empirically estimates cross-tour scoring offsets (`DPWT ≈ -0.64`, `KFT ≈ -0.57` strokes/round vs. PGA Tour) from overlapping players so European and Korn Ferry entrants are rated on the exact same PGA Tour Strokes Gained scale (`0.00` = PGA Tour average).
   - Adjusts every round for the average pre-tournament skill of that week's field.
2. **Skill & Recent Form Blending:**
   - **65% Long-Term Skill** (`65`-round half-life) + **35% Recent Form** (`10`-round half-life, ~last 2.5–3 events), tuned strictly on 2025 Validation and verified out-of-sample on untouched 2026 Holdout (`Win Log-Loss: 4.2095` vs. `4.7350` naive baseline and `4.2274` v1 course-agnostic baseline).
   - Decaying rookie prior (`-0.55` PGA prior tapering toward `0.00` over a player's first 40 rounds) prevents over-shrinking established superstars while still regularizing small samples.
3. **Course-Aware Adjustments (v2 — Turf Fit + Per-Course SG-Profile Ridge):**
   - **Turf / Grass Fit** (`k = 150` Empirical Bayes shrinkage): pools each player's strictly prior residual SG across Bermuda, Bentgrass, Poa Annua, and Links/Fescue venues.
   - **Per-Course SG-Profile Fit** (Ridge `λ = 500`, requires ≥100 prior venue rounds): learns shrunk venue-specific weights on `(SG:OTT, SG:APP, SG:ARG, SG:Putt)` from recurring tournament history (`historical_sg_splits.csv` + live `pgatour.com` splits). Unseen venues gracefully fall back to `0.00` adjustment.
4. **Exact Outright Win Probability, Power Devig & Quarter-Kelly (`Golf/odds.py`):**
   - Computes exact 72-hole outright win probabilities via 160-point Gaussian numerical integration (`σ_round = 2.83`, empirically calibrated on 2023–2025 PGA Tour scorecards).
   - Pulls live **FanDuel American outright odds** and current-season **4-component Strokes Gained splits (`OTT`, `APP`, `ARG`, `Putt`)** directly from `pgatour.com` (zero paid API keys).
   - Outputs fair American odds, power-devigged market probability, EV %, and Quarter-Kelly bankroll sizing (capped at 3%).
5. **Weekly State Machine (`Golf/golf_weekly_runner.py`):**
   - Publishes `docs/data/golf/latest.json` for GitHub Pages.
   - Refreshes field and live FanDuel odds prior to Round 1 tee-off, then locks pre-tournament predictions & closing odds once the tournament goes live (`in` / `post`) while updating live/final leaderboard standings.

## Quickstart

```bash
cd Golf
pip install -r requirements.txt
python3 model.py
python3 golf_weekly_runner.py
python3 run_backtest.py
```
