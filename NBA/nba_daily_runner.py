"""
Incremental Daily NBA Hybrid Spread Runner & GitHub Pages JSON Exporter.

Combines MLB's [PROJ] -> [OFF] lineup-polling state machine with CBB's EM-BMA spread output:
  1. Loads rolling team & player state from prior 2 seasons + current season-to-date logs.
  2. Fetches today's ESPN scoreboard (DraftKings spreads) & structured injury report.
  3. Re-evaluates Preview games when official starting lineups lock ([PROJ] -> [OFF]).
  4. Freezes pregame predictions & spreads once a game transitions to Live / Final.
  5. Writes docs/data/nba/latest.json for GitHub Pages.
"""

import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

import nba_data_layer as ndl
import nba_model_builder as nmb
from nba_model_builder import EnsembleModel  # noqa: F401 (pickle compatibility)

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")


def _format_pt_time(iso_utc: str | None) -> str:
    if not iso_utc:
        return ""
    try:
        dt = datetime.fromisoformat(iso_utc.replace("Z", "+00:00")).astimezone(PACIFIC_TZ)
        return dt.strftime("%-I:%M %p PT")
    except Exception:
        return ""


_SWAP_PAIRS = (
    ("home_b2b", "away_b2b"),
    ("home_3in4", "away_3in4"),
    ("home_off_vs_away_def", "away_off_vs_home_def"),
    ("home_off_delta", "away_off_delta"),
    ("home_def_delta", "away_def_delta"),
)

_NEGATE_COLS = (
    "rest_diff",
    "net_rating_diff",
    "recent_net_rating_diff",
    "sos_diff",
    "net_talent_diff",
    "playoff_talent_interaction",
    "net_avail_delta_diff",
    "usg_gap_diff",
    "efg_matchup_diff",
    "tov_matchup_diff",
    "orb_matchup_diff",
    "ftr_matchup_diff",
    "three_par_matchup_diff",
)


def _swap_home_away_features(df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of feature rows with Home and Away roles swapped (altitude_hca=0)."""
    swapped = df.copy()
    if "altitude_hca" in swapped.columns:
        swapped["altitude_hca"] = 0.0
    for h_col, a_col in _SWAP_PAIRS:
        if h_col in swapped.columns and a_col in swapped.columns:
            swapped[h_col], swapped[a_col] = df[a_col].values, df[h_col].values
    for col in _NEGATE_COLS:
        if col in swapped.columns:
            swapped[col] = -df[col].values
    return swapped


def _predict_with_ensemble(model: EnsembleModel, X: np.ndarray) -> np.ndarray:
    preds = np.column_stack([m["model"].predict(X) for m in model.model_list])
    raw = np.dot(preds, model.weights)
    return float(model.cal_slope) * raw + float(model.cal_intercept)


def run_daily_slate(
    target_date: str | None = None,
    json_path: str = "../docs/data/nba/latest.json",
    force_full: bool | None = None,
) -> pd.DataFrame:
    now_pt = datetime.now(PACIFIC_TZ)
    slate_dt = pd.to_datetime(target_date) if target_date else pd.Timestamp(now_pt.date())
    slate_str = slate_dt.strftime("%Y-%m-%d")

    # Auto-select Early-Season vs Full-Season model (Oct 1 - Nov 15 -> Early)
    if force_full is not None:
        use_full = force_full
    else:
        use_full = not (slate_dt.month == 10 or (slate_dt.month == 11 and slate_dt.day <= 15))

    base_dir = os.path.dirname(os.path.abspath(__file__))
    model_file = "nba_model.pickle" if use_full else "nba_early_model.pickle"
    model = nmb.import_nba_model(folder_path=base_dir, file_name=model_file)
    feature_cols = model.feature_columns or (nmb.FULL_FEATURE_COLUMNS if use_full else nmb.EARLY_FEATURE_COLUMNS)
    print(f"Using {'FULL' if use_full else 'EARLY-SEASON'} NBA model ({model_file}) for {slate_str}")

    dl = ndl.NbaDataLayer()
    games = dl.fetch_espn_scoreboard(target_date=slate_str)
    if not games:
        print(f"No NBA games found for {slate_str}.")
        return pd.DataFrame()

    # Load existing latest.json to preserve frozen Live/Final pregame picks
    existing_by_id = {}
    if json_path and os.path.exists(json_path):
        try:
            with open(json_path, "r", encoding="utf-8") as f:
                prev_payload = json.load(f)
            if prev_payload.get("slate_date") == slate_str:
                for rec in prev_payload.get("games", []):
                    existing_by_id[str(rec.get("espn_id"))] = rec
        except Exception:
            pass

    state_path = os.path.join(base_dir, "nba_state.json")
    if os.path.exists(state_path):
        state = dl.load_state_json(state_path)
        ingested = dl.sync_state_from_espn(state, up_to_date=slate_str)
        if ingested > 0:
            dl.save_state_json(state, state_path)
            print(f"Synced {ingested} newly completed NBA games from ESPN into {state_path}")
    else:
        cur_season = ndl.current_nba_season_end_year(slate_dt.to_pydatetime())
        seasons = [cur_season - 2, cur_season - 1, cur_season]
        _, state = dl.build_historical_dataset(seasons=seasons, include_playoffs=True, return_state=True)
        dl.save_state_json(state, state_path)
        print(f"Bootstrapped NBA state snapshot to {state_path}")

    inj_map = dl.fetch_espn_injuries()

    feat_df = dl.build_live_features(games, state, inj_map, target_date=slate_str)
    if feat_df.empty:
        print("Could not match any NBA teams for today's slate.")
        return pd.DataFrame()

    preds = _predict_with_ensemble(model, feat_df[feature_cols].to_numpy())
    if "neutral" in feat_df.columns:
        neutral_mask = feat_df["neutral"].fillna(0).astype(int).to_numpy() == 1
        if np.any(neutral_mask):
            swapped_df = _swap_home_away_features(feat_df.loc[neutral_mask, feature_cols])
            rev_preds = _predict_with_ensemble(model, swapped_df[feature_cols].to_numpy())
            preds[neutral_mask] = 0.5 * (preds[neutral_mask] - rev_preds)
    feat_df["prediction"] = np.round(preds, 2)

    output_records = []
    for row in feat_df.to_dict("records"):
        eid = str(row["espn_id"])
        prev = existing_by_id.get(eid)

        # Freeze pregame prediction & spread once game goes Live or Final
        if prev and row["status"] in ("Live", "Final") and prev.get("prediction") is not None:
            pred_val = prev["prediction"]
            spread_val = prev.get("spread")
            lineup_status = prev.get("lineup_status", "OFF")
        else:
            pred_val = float(row["prediction"])
            spread_val = row.get("spread")
            lineup_status = "OFF" if row.get("both_official") else "PROJ"

        diff_val = round(pred_val - float(spread_val), 2) if spread_val is not None else None
        tip_pt_str = _format_pt_time(row.get("tip_utc"))
        output_records.append({
            "espn_id": eid,
            "date": slate_str,
            "tip_pt": tip_pt_str,
            "start_time_utc": row.get("tip_utc", ""),
            "start_time_pt": tip_pt_str,
            "status": row["status"],
            "game_state": row["status"],
            "status_detail": row.get("status_detail", ""),
            "lineup_status": lineup_status,
            "is_playoffs": int(row.get("is_playoffs", 0)),
            "neutral": int(row.get("neutral", 0)),
            "away_abbr": row["away_abbr"],
            "home_abbr": row["home_abbr"],
            "away_name": row["away_name"],
            "home_name": row["home_name"],
            "away_score": row.get("away_score"),
            "home_score": row.get("home_score"),
            "spread": spread_val,
            "prediction": pred_val,
            "difference": diff_val,
            "home_off_delta": round(float(row["home_off_delta"]), 2),
            "home_def_delta": round(float(row["home_def_delta"]), 2),
            "away_off_delta": round(float(row["away_off_delta"]), 2),
            "away_def_delta": round(float(row["away_def_delta"]), 2),
            "home_inj_delta": round(float(row.get("home_inj_delta", 0.0)), 2),
            "away_inj_delta": round(float(row.get("away_inj_delta", 0.0)), 2),
            "home_injuries": row.get("home_injuries", []),
            "away_injuries": row.get("away_injuries", []),
        })

    out_df = pd.DataFrame(output_records)

    if json_path:
        os.makedirs(os.path.dirname(os.path.abspath(json_path)), exist_ok=True)
        payload = {
            "slate_date": slate_str,
            "updated_at": now_pt.strftime("%Y-%m-%d %I:%M %p %Z"),
            "model_mode": "FULL" if use_full else "EARLY",
            "games": output_records,
        }
        with open(json_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)
        print(f"Exported {len(output_records)} NBA games to {json_path}")

    return out_df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run daily NBA Hybrid Spread predictions.")
    parser.add_argument("--date", default=None, help="Target date (YYYY-MM-DD). Defaults to today (PT).")
    parser.add_argument("--json-path", default="../docs/data/nba/latest.json")
    args = parser.parse_args()

    df = run_daily_slate(target_date=args.date, json_path=args.json_path)
    if not df.empty:
        cols = [
            "lineup_status", "away_abbr", "home_abbr", "status",
            "spread", "prediction", "difference",
            "away_off_delta", "home_off_delta",
        ]
        print("\n" + df[cols].to_string(index=False))
