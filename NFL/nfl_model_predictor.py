import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

import nfl_data_layer as ndl
import nfl_model_builder as nmb
from nfl_model_builder import EnsembleModel  # noqa: F401

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")


def create_ensemble_fit_table(model_list, features):
    forecast_fit_table = pd.DataFrame()
    for model in model_list:
        forecast_fit_table[f"{model['name']}_FIT"] = model["model"].predict(features)
    return forecast_fit_table


def _flip_neutral_features(df):
    """Construct the exact swapped (home <-> away) feature DataFrame for neutral-site symmetrization."""
    flipped = df.copy()
    for a_col, h_col in (("away_short_rest", "home_short_rest"), ("away_long_rest", "home_long_rest")):
        if a_col in flipped.columns and h_col in flipped.columns:
            flipped[a_col], flipped[h_col] = df[h_col].values, df[a_col].values
    for col in ("net_epa", "qb_epa_diff"):
        if col in flipped.columns:
            flipped[col] = -df[col].values
    swap_neg_pairs = (
        ("home_off_epa_matchup", "away_off_epa_matchup"),
        ("home_pass_epa_matchup", "away_pass_epa_matchup"),
        ("home_rush_epa_matchup", "away_rush_epa_matchup"),
    )
    for h_col, a_col in swap_neg_pairs:
        if h_col in flipped.columns and a_col in flipped.columns:
            flipped[h_col], flipped[a_col] = -df[a_col].values, -df[h_col].values
    return flipped


def predict_week(start_date=None, end_date=None, output_csv="nfl_predictions.csv", force_full=None):
    now_pt = datetime.now(PACIFIC_TZ)
    ref_date = pd.Timestamp(now_pt.date()) if start_date is None else pd.to_datetime(start_date)

    week_start = ref_date if start_date is None else pd.to_datetime(start_date)
    week_end = pd.to_datetime(end_date) if end_date else week_start + pd.DateOffset(days=6)

    if force_full is not None:
        use_full = force_full
    else:
        use_full = (ref_date.month > 9) or (ref_date.month <= 2)

    model_file = "nfl_full_model.pickle" if use_full else "nfl_model.pickle"
    feature_cols = nmb.FULL_FEATURE_COLUMNS if use_full else nmb.EARLY_FEATURE_COLUMNS
    print(f"Using {'FULL' if use_full else 'EARLY-SEASON'} NFL model ({model_file}) for {week_start.date()} to {week_end.date()}")

    nfl_model = nmb.import_nfl_model(file_name=model_file)
    nfl_data = ndl.NflDataLayer()

    data = nfl_data.create_dataframe(week_start, week_end)
    if data.empty:
        print(f"No upcoming NFL games found for {week_start.date()} to {week_end.date()}.")
        empty_df = pd.DataFrame(
            columns=["date", "away_name", "home_name", "neutral", "spread", "prediction", "difference"]
        )
        empty_df.to_csv(output_csv, index=False)
        return empty_df

    model_data = data.copy()
    model_data["neutral"] = np.where(model_data["neutral"] == 1, 1, 0)
    game_features = model_data[feature_cols].to_numpy()

    ensemble_preds = create_ensemble_fit_table(nfl_model.model_list, game_features)
    cal_slope = getattr(nfl_model, 'cal_slope', 1.0)
    cal_intercept = getattr(nfl_model, 'cal_intercept', 0.0)
    predictions = cal_slope * np.dot(ensemble_preds, nfl_model.weights) + cal_intercept

    # Exact neutral-site symmetry: average (A vs B) and -(B vs A) so designated home/away order cannot bias margin
    neutral_mask = model_data["neutral"].to_numpy() == 1
    if np.any(neutral_mask):
        flipped_df = _flip_neutral_features(model_data.loc[neutral_mask])
        flipped_preds = create_ensemble_fit_table(nfl_model.model_list, flipped_df[feature_cols].to_numpy())
        rev_predictions = cal_slope * np.dot(flipped_preds, nfl_model.weights) + cal_intercept
        predictions[neutral_mask] = 0.5 * (predictions[neutral_mask] - rev_predictions)

    cols = ["date", "away_name", "home_name", "neutral", "spread"] + [
        c for c in ("start_time_utc", "start_time_pt", "away_qb", "home_qb", "starter_qb_out", "starter_qb_questionable") if c in data.columns
    ]
    results = data[cols].copy()

    # Empirically backtested (2014-2024, n=3,010) non-QB Fresh Starter Out adjustment (+0.79 pts/unit):
    # weights Out (1.0) / Doubtful (0.5) non-QB players with >=40% snap share who played in the last 3 weeks.
    season_yr = ref_date.year if ref_date.month >= 8 else ref_date.year - 1
    fresh_scores = _compute_nfl_fresh_starter_inj_scores(season_yr)
    away_inj_sc = [round(fresh_scores.get(an, 0.0), 3) for an in results["away_name"]]
    home_inj_sc = [round(fresh_scores.get(hn, 0.0), 3) for hn in results["home_name"]]
    non_qb_adjs = [
        round(float(np.clip(0.79 * (a_sc - h_sc), -3.5, 3.5)), 2)
        for a_sc, h_sc in zip(away_inj_sc, home_inj_sc)
    ]

    results["non_qb_inj_adj"] = non_qb_adjs
    results["prediction"] = np.round(predictions + np.asarray(non_qb_adjs), 2)
    results["difference"] = np.round(results["prediction"] - results["spread"], 2)

    try:
        import sys
        tracking_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tracking"))
        if tracking_dir not in sys.path:
            sys.path.insert(0, tracking_dir)
        from pit_logger import append_pit_features

        pit_cols = ["date", "away_name", "home_name", "neutral", "spread"] + [
            c for c in nmb.FULL_FEATURE_COLUMNS if c in model_data.columns and c != "neutral"
        ]
        pit_df = model_data[pit_cols].copy()
        pit_df["away_fresh_starter_out"] = away_inj_sc
        pit_df["home_fresh_starter_out"] = home_inj_sc
        pit_df["non_qb_inj_adj"] = non_qb_adjs
        pit_df["prediction"] = results["prediction"].values
        pit_df["difference"] = results["difference"].values
        pit_df = pit_df.drop_duplicates(subset=["away_name", "home_name"])
        append_pit_features("nfl", pit_df, slate_date=ref_date.strftime("%Y-%m-%d"))
    except Exception as exc:
        print(f"[WARN] Could not log NFL PIT features: {exc}")

    results = results.drop_duplicates(subset=["away_name", "home_name"]).sort_values(
        ["date", "away_name"]
    )
    results.to_csv(output_csv, index=False)
    return results


_NFL_NON_QB_POS_WEIGHTS = {
    "WR": 1.0, "T": 1.0, "OT": 1.0, "CB": 1.0, "DE": 1.0, "OLB": 0.9, "EDGE": 1.0,
    "G": 0.6, "OG": 0.6, "C": 0.6, "DT": 0.6, "NT": 0.6, "LB": 0.6, "ILB": 0.6, "MLB": 0.6,
    "S": 0.6, "FS": 0.6, "SS": 0.6, "DB": 0.6, "TE": 0.6, "RB": 0.5, "FB": 0.2,
    "K": 0.2, "P": 0.1, "LS": 0.1,
}


def _norm_player_key(name):
    return "".join(ch for ch in str(name).lower() if ch.isalnum())


def _compute_nfl_fresh_starter_inj_scores(season_yr):
    """
    Return {canonical_team_name: fresh_starter_out_score} using live ESPN NFL injuries
    filtered by nflverse current-season snap counts (>=40% avg snap share and played in last 3 weeks).
    Best-effort: returns {} on Week 1 or if either feed is unavailable.
    """
    try:
        import requests
        snaps_url = f"https://github.com/nflverse/nflverse-data/releases/download/snap_counts/snap_counts_{season_yr}.csv"
        snaps = pd.read_csv(
            snaps_url,
            usecols=["team", "week", "player", "offense_pct", "defense_pct"],
        )
        if snaps.empty:
            return {}
        snaps["canon_team"] = snaps["team"].map(ndl.ABBR_TO_CANONICAL).fillna(snaps["team"])
        snaps["pkey"] = snaps["player"].map(_norm_player_key)
        snaps["max_pct"] = snaps[["offense_pct", "defense_pct"]].fillna(0.0).max(axis=1)
        max_wk = int(snaps["week"].max())

        snap_hist = {}
        for r in snaps.itertuples(index=False):
            if r.max_pct > 0:
                snap_hist.setdefault((r.canon_team, r.pkey), []).append((int(r.week), float(r.max_pct)))

        inj_json = requests.get(
            "https://site.api.espn.com/apis/site/v2/sports/football/nfl/injuries",
            timeout=15,
        ).json()

        # Map ESPN displayName (e.g. "Los Angeles Rams") -> canonical name (e.g. "LA Rams")
        espn_to_canon = {}
        for canon in set(ndl.ABBR_TO_CANONICAL.values()):
            espn_to_canon[canon.lower().replace("la ", "los angeles ").replace("ny ", "new york ")] = canon

        scores = {}
        for grp in inj_json.get("injuries", []):
            dn = str(grp.get("displayName", "")).lower().strip()
            canon = None
            for k, v in espn_to_canon.items():
                if dn.startswith(k) or k in dn:
                    canon = v
                    break
            if not canon:
                continue
            total = 0.0
            for inj in grp.get("injuries", []):
                st = str(inj.get("status", ""))
                if st not in ("Out", "Doubtful"):
                    continue
                ath = inj.get("athlete", {})
                pos = str(ath.get("position", {}).get("abbreviation", "")).upper()
                if pos == "QB":
                    continue
                pname = ath.get("displayName") or ath.get("shortName") or ""
                sh = snap_hist.get((canon, _norm_player_key(pname)), [])
                if not sh:
                    continue
                avg_pct = float(np.mean([p for _, p in sh]))
                played_recent3 = any(w >= max_wk - 2 for w, _ in sh)
                if avg_pct >= 0.40 and played_recent3:
                    st_w = 1.0 if st == "Out" else 0.5
                    total += st_w * _NFL_NON_QB_POS_WEIGHTS.get(pos, 0.4) * avg_pct
            if total > 0:
                scores[canon] = total
        return scores
    except Exception as exc:
        print(f"Skipping NFL fresh-starter injury adjustment ({exc})")
        return {}



def _fetch_espn_nfl_injuries(max_per_team=3):
    """Fetch Out/Doubtful NFL injuries (plus Questionable QBs) from ESPN (best-effort, never fails predictions)."""
    try:
        import requests
        data = requests.get("https://site.api.espn.com/apis/site/v2/sports/football/nfl/injuries", timeout=15).json()
        out = {}
        for grp in data.get("injuries", []):
            tname = grp.get("displayName", "")
            items = []
            for inj in grp.get("injuries", []):
                st = str(inj.get("status", ""))
                ath = inj.get("athlete", {})
                pos = ath.get("position", {}).get("abbreviation", "")
                if st not in ("Out", "Doubtful") and not (pos == "QB" and st == "Questionable"):
                    continue
                name = ath.get("shortName") or ath.get("displayName", "")
                st_prio = 0 if st == "Out" else (1 if st == "Doubtful" else 2)
                prio = (0 if pos == "QB" else 1, st_prio)
                items.append((prio, f"{name} ({pos}, {st})"))
            items.sort(key=lambda x: x[0])
            out[tname] = [x[1] for x in items[:max_per_team]]
        return out
    except Exception as exc:
        print(f"Skipping ESPN NFL injury watch ({exc})")
        return {}


def _match_espn_nfl_team(canonical, espn_map):
    if not espn_map:
        return []
    c_low = str(canonical).lower().replace("la ", "los angeles ").replace("ny ", "new york ").strip()
    for k, v in espn_map.items():
        if k.lower().startswith(c_low):
            return v
    return []

def export_github_pages_json(results_df, target_date=None, data_dir="../docs/data/nfl"):
    """Overwrite latest.json for the GitHub Pages dashboard (no daily archive bloat)."""
    if not data_dir:
        return None
    os.makedirs(data_dir, exist_ok=True)

    now_pt = datetime.now(PACIFIC_TZ)
    slate_date = (
        pd.to_datetime(target_date).strftime("%Y-%m-%d")
        if target_date
        else now_pt.strftime("%Y-%m-%d")
    )

    records = json.loads(results_df.copy().to_json(orient="records"))
    inj_map = _fetch_espn_nfl_injuries()
    for r in records:
        r["away_injuries"] = _match_espn_nfl_team(r.get("away_name", ""), inj_map)
        r["home_injuries"] = _match_espn_nfl_team(r.get("home_name", ""), inj_map)
    payload = {
        "slate_date": slate_date,
        "updated_at": now_pt.strftime("%Y-%m-%d %I:%M %p %Z"),
        "games": records,
    }

    latest_path = os.path.join(data_dir, "latest.json")
    with open(latest_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(f"Exported {len(records)} NFL games to {latest_path}.")
    return latest_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run daily NFL spread predictions (upcoming 7-day slate).")
    parser.add_argument("--start-date", default=None, help="Start date (YYYY-MM-DD). Defaults to today (PT).")
    parser.add_argument("--end-date", default=None, help="End date (YYYY-MM-DD). Defaults to start + 6 days.")
    parser.add_argument("--output", default="nfl_predictions.csv", help="Output CSV path.")
    parser.add_argument("--json-dir", default="../docs/data/nfl", help="Directory for GitHub Pages JSON output.")
    args = parser.parse_args()

    preds_df = predict_week(
        start_date=args.start_date, end_date=args.end_date, output_csv=args.output
    )
    print(f"\nNFL Predictions ({len(preds_df)} games):")
    if not preds_df.empty:
        print(preds_df.to_string(index=False))
    if args.json_dir:
        export_github_pages_json(preds_df, target_date=args.start_date, data_dir=args.json_dir)
