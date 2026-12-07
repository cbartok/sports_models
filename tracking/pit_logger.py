"""
Append-only Point-in-Time (PIT) pre-game feature logger for CBB, CFB, and NFL.

Saves each day's exact pre-game predictive features (e.g., live KenPom, TeamRankings,
Four Factors, SP+/FPI/EPA, HCA, rest, spreads, and model predictions) into
`tracking/pit_features_<sport>.csv` so future models can be trained on true
point-in-time historical snapshots with zero end-of-season lookahead bias.
"""

import os
from datetime import datetime
from zoneinfo import ZoneInfo

import pandas as pd

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
TRACKING_DIR = os.path.dirname(os.path.abspath(__file__))


def append_pit_features(sport: str, df: pd.DataFrame, slate_date: str | None = None) -> str | None:
    """
    Append pre-game feature rows for `sport` ('cbb', 'cfb', 'nfl') to
    `tracking/pit_features_<sport>.csv`, deduplicating by (date, away_name, home_name)
    so same-day re-runs update cleanly without creating duplicate rows.
    """
    if df is None or df.empty:
        return None

    out_path = os.path.join(TRACKING_DIR, f"pit_features_{sport.lower()}.csv")
    now_pt = datetime.now(PACIFIC_TZ)
    slate_str = slate_date or now_pt.strftime("%Y-%m-%d")

    snap = df.copy()
    snap.insert(0, "slate_date", slate_str)
    snap["logged_at_pt"] = now_pt.strftime("%Y-%m-%d %H:%M %Z")

    # Round floats to 4 decimals to keep CSV compact and clean in git diffs
    for col in snap.select_dtypes(include=["float", "float64", "float32"]).columns:
        snap[col] = snap[col].round(4)

    dedup_cols = [c for c in ("slate_date", "date", "away_name", "home_name") if c in snap.columns]
    if os.path.exists(out_path) and os.path.getsize(out_path) > 0:
        try:
            existing = pd.read_csv(out_path)
            combined = pd.concat([existing, snap], ignore_index=True)
        except Exception:
            combined = snap
    else:
        combined = snap

    if dedup_cols:
        combined = combined.drop_duplicates(subset=dedup_cols, keep="last")

    combined.to_csv(out_path, index=False)
    print(f"Logged {len(snap)} PIT feature rows to {out_path} (total: {len(combined)})")
    return out_path
