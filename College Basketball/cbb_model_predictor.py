import argparse
import json
import os
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

import cbb_data_layer as cdl
import cbb_model_builder as cmb
from cbb_model_builder import EnsembleModel  # noqa: F401 (kept for pickle compatibility)

PACIFIC_TZ = ZoneInfo("America/Los_Angeles")
BIG_SPREAD_THRESHOLD = 25.0
BIG_SPREAD_EARLY_SCALE = 1.0392  # Historically fit 1-param tail scale on |close| >= 20 early-PIT games


def create_ensemble_fit_table(model_list, features):
    """Create a DataFrame of predictions for all models in the ensemble."""
    forecast_fit_table = pd.DataFrame()
    for model in model_list:
        forecast_fit_table[f"{model['name']}_FIT"] = model["model"].predict(features)
    return forecast_fit_table


def _flip_neutral_features(df):
    """Construct the exact swapped (home <-> away) feature DataFrame for neutral-site symmetrization."""
    flipped = df.copy()
    if "team_hca" in flipped.columns:
        flipped["team_hca"] = 0.0
    for a_col, h_col in (("away_short_rest", "home_short_rest"), ("away_long_rest", "home_long_rest")):
        if a_col in flipped.columns and h_col in flipped.columns:
            flipped[a_col], flipped[h_col] = df[h_col].values, df[a_col].values
    for col in (
        "team_rankings_rating",
        "strength_of_schedule",
        "pit_tr_raw",
        "pit_sos_raw",
        "prior_tr_raw",
        "prior_decay",
    ):
        if col in flipped.columns:
            flipped[col] = -df[col].values
    swap_neg_pairs = (
        ("home_ken_pom", "away_ken_pom"),
        ("home_efficiency", "away_efficiency"),
        ("home_rebounding", "away_rebounding"),
        ("home_turnover_rate", "away_turnover_rate"),
        ("home_ft_rate", "away_ft_rate"),
    )
    for h_col, a_col in swap_neg_pairs:
        if h_col in flipped.columns and a_col in flipped.columns:
            flipped[h_col], flipped[a_col] = -df[a_col].values, -df[h_col].values
    return flipped


def _predict_with_symmetry(cbb_model, model_data, feature_cols):
    """Run BMA ensemble + piecewise calibration with exact neutral-site home/away symmetry."""
    game_features = model_data[feature_cols].to_numpy()
    ensemble_preds = create_ensemble_fit_table(cbb_model.model_list, game_features)
    predictions = cmb.apply_calibration(
        np.dot(ensemble_preds, cbb_model.weights), cbb_model
    )

    neutral_mask = model_data["neutral"].to_numpy() == 1
    if np.any(neutral_mask):
        flipped_df = _flip_neutral_features(model_data.loc[neutral_mask])
        flipped_preds = create_ensemble_fit_table(
            cbb_model.model_list, flipped_df[feature_cols].to_numpy()
        )
        rev_predictions = cmb.apply_calibration(
            np.dot(flipped_preds, cbb_model.weights), cbb_model
        )
        predictions[neutral_mask] = 0.5 * (predictions[neutral_mask] - rev_predictions)
    return predictions


def _log_cbb_pit_features(model_data, results_df, todays_date):
    """Persist pre-game CBB features (including live KenPom + TeamRankings) for future PIT training."""
    try:
        import sys
        tracking_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tracking"))
        if tracking_dir not in sys.path:
            sys.path.insert(0, tracking_dir)
        from pit_logger import append_pit_features

        feature_cols = [
            c for c in (
                ["date", "away_name", "home_name", "neutral", "spread"]
                + cmb.FEATURE_COLUMNS
                + [c for c in cmb.EARLY_FEATURE_COLUMNS if c not in cmb.FEATURE_COLUMNS]
                + ["pred_full", "pred_early", "prediction", "difference"]
            )
            if c in model_data.columns or c in results_df.columns
        ]
        # De-duplicate preserving order
        seen = set()
        ordered_cols = []
        for c in feature_cols:
            if c not in seen:
                seen.add(c)
                ordered_cols.append(c)

        merged = model_data.copy()
        for col in ("pred_full", "pred_early", "prediction", "difference"):
            if col in results_df.columns:
                merged[col] = results_df[col].values
        merged = merged[merged["date"] == f"{todays_date.strftime('%b')} {todays_date.day}"].drop_duplicates(
            subset=["away_name", "home_name"]
        )
        append_pit_features("cbb", merged[[c for c in ordered_cols if c in merged.columns]], slate_date=todays_date.strftime("%Y-%m-%d"))
    except Exception as exc:
        print(f"[WARN] Could not log CBB PIT features: {exc}")


def predict_games(target_date=None, model_path=None, output_csv="cbb_predictions.csv", force_full=None):
    """Fetch games + features + current spreads for target_date (Pacific) and run the BMA ensemble."""
    if target_date is None:
        now_pt = datetime.now(PACIFIC_TZ)
        todays_date = pd.Timestamp(now_pt.date())
    else:
        todays_date = pd.to_datetime(target_date)

    date_label = f"{todays_date.strftime('%b')} {todays_date.day}"

    is_pure_early = todays_date.month == 11 and todays_date.day <= 25
    is_blend_window = (
        (todays_date.month == 11 and todays_date.day > 25)
        or todays_date.month == 12
        or (todays_date.month == 1 and todays_date.day <= 15)
    )
    use_blend = (model_path is None) and (force_full is None) and is_blend_window
    use_full = True if force_full is True else (False if force_full is False else not (is_pure_early or is_blend_window))

    cbb_data = cdl.CbbDataLayer()

    if use_blend:
        print(f"Using 50/50 BLEND (Full KenPom+TR + PIT Early-Season) CBB models for {date_label}")
        data = cbb_data.create_dataframe(todays_date, todays_date, early_season=False)
    else:
        resolved_model = model_path or ("cbb_model.pickle" if use_full else "cbb_early_model.pickle")
        print(f"Using {'FULL' if use_full else 'EARLY-SEASON (PIT)'} CBB model ({resolved_model}) for {date_label}")
        data = cbb_data.create_dataframe(todays_date, todays_date, early_season=not use_full)

    if data.empty:
        print(f"No upcoming D1 games found for {date_label}.")
        empty_df = pd.DataFrame(
            columns=["date", "away_name", "home_name", "neutral", "spread", "prediction", "difference"]
        )
        empty_df.to_csv(output_csv, index=False)
        return empty_df

    model_data = data.copy()
    model_data["neutral"] = np.where(model_data["neutral"] == 1, 1, 0)

    pred_full = None
    pred_early = None
    if use_blend:
        full_model = cmb.import_cbb_model(file_name="cbb_model.pickle")
        early_model = cmb.import_cbb_model(file_name="cbb_early_model.pickle")
        pred_full = _predict_with_symmetry(full_model, model_data, cmb.FEATURE_COLUMNS)

        # Attach PIT early features onto the same full-feature rows (retaining live KenPom for logging)
        model_data = cbb_data._merge_early_pit_features(model_data, target_date=todays_date)
        pit_valid = model_data[cmb.EARLY_FEATURE_COLUMNS].notna().all(axis=1).to_numpy()
        pred_early = pred_full.copy()
        if np.any(pit_valid):
            pred_early[pit_valid] = _predict_with_symmetry(
                early_model, model_data.loc[pit_valid], cmb.EARLY_FEATURE_COLUMNS
            )
        predictions = 0.5 * pred_full + 0.5 * pred_early
        big_mask = (model_data["spread"].abs().to_numpy(dtype=float, na_value=0.0) >= BIG_SPREAD_THRESHOLD) & pit_valid
        if np.any(big_mask):
            predictions[big_mask] = pred_early[big_mask] * BIG_SPREAD_EARLY_SCALE
            print(f"Applied 25+ blowout override (pred_early * {BIG_SPREAD_EARLY_SCALE:.4f}) to {int(np.sum(big_mask))} games.")
    else:
        resolved_model = model_path or ("cbb_model.pickle" if use_full else "cbb_early_model.pickle")
        feature_cols = cmb.FEATURE_COLUMNS if use_full else cmb.EARLY_FEATURE_COLUMNS
        cbb_model = cmb.import_cbb_model(file_name=resolved_model)
        predictions = _predict_with_symmetry(cbb_model, model_data, feature_cols)
        big_mask = model_data["spread"].abs().to_numpy(dtype=float, na_value=0.0) >= BIG_SPREAD_THRESHOLD
        if use_full:
            pred_full = predictions.copy()
            if np.any(big_mask) and model_path is None:
                try:
                    early_model = cmb.import_cbb_model(file_name="cbb_early_model.pickle")
                    model_data = cbb_data._merge_early_pit_features(model_data, target_date=todays_date)
                    pit_valid = model_data[cmb.EARLY_FEATURE_COLUMNS].notna().all(axis=1).to_numpy()
                    apply_mask = big_mask & pit_valid
                    if np.any(apply_mask):
                        pred_early = pred_full.copy()
                        pred_early[apply_mask] = _predict_with_symmetry(
                            early_model, model_data.loc[apply_mask], cmb.EARLY_FEATURE_COLUMNS
                        )
                        predictions[apply_mask] = pred_early[apply_mask] * BIG_SPREAD_EARLY_SCALE
                        print(f"Applied 25+ blowout override (pred_early * {BIG_SPREAD_EARLY_SCALE:.4f}) to {int(np.sum(apply_mask))} games.")
                except Exception as exc:
                    print(f"[WARN] Could not apply 25+ early-PIT override: {exc}")
        else:
            pred_early = predictions.copy()
            if np.any(big_mask):
                predictions[big_mask] = pred_early[big_mask] * BIG_SPREAD_EARLY_SCALE
                print(f"Applied 25+ blowout override (pred_early * {BIG_SPREAD_EARLY_SCALE:.4f}) to {int(np.sum(big_mask))} games.")
            # Best-effort live KenPom capture during Nov 1-25 so opening-week PIT logs include KenPom too
            try:
                kp = cbb_data.pull_ken_pom_data(year=None)
                kp_o = dict(zip(kp["name"], kp["ken_pom_offense"]))
                kp_d = dict(zip(kp["name"], kp["ken_pom_defense"]))
                model_data["home_ken_pom"] = model_data["home_name"].map(kp_o) + model_data["away_name"].map(kp_d)
                model_data["away_ken_pom"] = -model_data["away_name"].map(kp_o) - model_data["home_name"].map(kp_d)
            except Exception as exc:
                print(f"[WARN] Optional opening-week KenPom log skipped: {exc}")

    results = data[["away_name", "home_name", "date", "neutral", "spread"]].copy()
    results["prediction"] = np.round(predictions, 2)

    # Backyard-only semi-home adjustment on neutral-site games (<=150 mi vs >=300 mi, capped +/-1.25 pts)
    game_venues = getattr(cbb_data, "_last_game_venues", {})
    semi_teams, semi_dists, semi_adjs = [], [], []
    try:
        import sys
        shared_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "shared"))
        if shared_dir not in sys.path:
            sys.path.insert(0, shared_dir)
        from semi_home import compute_semi_home

        for a, h, n_flag in zip(results["away_name"], results["home_name"], results["neutral"]):
            city, state_code = game_venues.get((str(a), str(h)), ("", ""))
            sh = compute_semi_home(a, h, city, state_code, neutral=int(n_flag or 0))
            semi_teams.append(sh["team"])
            semi_dists.append(sh["dist_mi"])
            semi_adjs.append(sh["adj"])
    except Exception as exc:
        print(f"[WARN] Semi-home adjustment skipped: {exc}")
        semi_teams = [None] * len(results)
        semi_dists = [None] * len(results)
        semi_adjs = [0.0] * len(results)

    results["semi_home_team"] = semi_teams
    results["semi_home_dist_mi"] = semi_dists
    results["semi_home_adj"] = semi_adjs
    results["prediction"] = np.round(results["prediction"] + np.asarray(semi_adjs, dtype=float), 2)
    results["difference"] = np.round(results["prediction"] - results["spread"], 2)

    log_results = results.copy()
    if pred_full is not None:
        log_results["pred_full"] = np.round(pred_full, 2)
    if pred_early is not None:
        log_results["pred_early"] = np.round(pred_early, 2)
    _log_cbb_pit_features(model_data, log_results, todays_date)

    results = results[results["date"] == date_label].drop_duplicates(
        subset=["away_name", "home_name"]
    )
    game_times = getattr(cbb_data, "_last_game_times", {})
    results["start_time_utc"] = [
        game_times.get((str(a), str(h)), ("", ""))[0]
        for a, h in zip(results["away_name"], results["home_name"])
    ]
    results["start_time_pt"] = [
        game_times.get((str(a), str(h)), ("", ""))[1]
        for a, h in zip(results["away_name"], results["home_name"])
    ]
    results = results[
        [
            "date", "start_time_utc", "start_time_pt", "away_name", "home_name",
            "neutral", "semi_home_team", "semi_home_dist_mi", "semi_home_adj",
            "spread", "prediction", "difference",
        ]
    ].sort_values(["start_time_utc", "away_name"])

    results.to_csv(output_csv, index=False)
    return results


def upload_to_google_sheets(
    results_df,
    sheet_id=None,
    sheet_name="CBB Model Predictions",
    worksheet_name="Today's Predictions",
):
    """Upload predictions DataFrame to a Google Sheet."""
    sa_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    key_path = os.path.join(os.path.dirname(os.getcwd()), "google.json")

    if not sa_json and not os.path.exists(key_path):
        print("Skipping Google Sheets upload (set GOOGLE_SERVICE_ACCOUNT_JSON or place google.json in repo root).")
        return False

    import gspread

    if sa_json:
        client = gspread.service_account_from_dict(json.loads(sa_json))
    else:
        client = gspread.service_account(filename=key_path)

    target_sheet_id = sheet_id or os.getenv("GOOGLE_SHEET_ID")
    spreadsheet = (
        client.open_by_key(target_sheet_id)
        if target_sheet_id
        else client.open(sheet_name)
    )

    try:
        ws = spreadsheet.worksheet(worksheet_name)
    except gspread.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(title=worksheet_name, rows=200, cols=10)

    updated_ts = datetime.now(PACIFIC_TZ).strftime("%Y-%m-%d %I:%M %p %Z")
    headers = [
        "Date",
        "Away Team",
        "Home Team",
        "Neutral Site",
        "Vegas Spread (+ = Home Fav)",
        "Model Prediction (+ = Home Fav)",
        "Edge (Pred - Spread)",
    ]

    clean_df = results_df.copy().fillna("")
    rows = [
        [f"Last Updated: {updated_ts}", "", "", "", "", "", ""],
        headers,
    ] + clean_df.values.tolist()

    ws.clear()
    ws.update(range_name="A1", values=rows)
    print(f"Uploaded {len(clean_df)} games to Google Sheet '{spreadsheet.title}' ({worksheet_name}).")
    return True



def _is_covers_entry_fresh(status, today, max_age_days=14):
    """Return False if a Covers status contains a report date older than max_age_days."""
    import re
    from datetime import timedelta
    m = re.search(r"\(\s*(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun),\s*([A-Z][a-z]{2}\s+\d{1,2})\s*\)", str(status))
    if not m:
        return True
    mon_day = m.group(1)
    parsed = None
    for yr in (today.year, today.year - 1):
        try:
            cand = datetime.strptime(f"{yr} {mon_day}", "%Y %b %d").date()
        except ValueError:
            continue
        if cand <= today + timedelta(days=1):
            parsed = cand
            break
    if parsed is None:
        return False
    return (today - parsed).days <= max_age_days


def _fetch_covers_injuries(url, max_per_team=3, max_age_days=14):
    """Fetch fresh Out/Doubtful injuries from Covers.com (best-effort, never fails predictions)."""
    try:
        import requests
        from bs4 import BeautifulSoup
        hdr = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"}
        resp = requests.get(url, headers=hdr, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "lxml")
        today = datetime.now(PACIFIC_TZ).date()
        parsed, cur = {}, None
        for tb in soup.find_all("table"):
            rows = [[" ".join(td.get_text(" ", strip=True).split()) for td in tr.find_all(["th", "td"])] for tr in tb.find_all("tr")]
            if not rows:
                continue
            if len(rows) == 1 and len(rows[0]) >= 3 and rows[0][2].startswith("("):
                cur = rows[0][1]
                parsed[cur] = []
            elif cur and rows[0][0] == "Player":
                items = []
                for row in rows[1:]:
                    if len(row) >= 3:
                        player, pos, status = row[0], row[1], row[2]
                        sl = status.lower()
                        if (sl.startswith("out") or sl.startswith("doubtful")) and _is_covers_entry_fresh(status, today, max_age_days=max_age_days):
                            st = "Out" if sl.startswith("out") else "Doubtful"
                            prio = (0 if pos == "QB" else 1, 0 if st == "Out" else 1)
                            items.append((prio, f"{player} ({pos}, {st})"))
                items.sort(key=lambda x: x[0])
                parsed[cur] = [x[1] for x in items[:max_per_team]]
        return parsed
    except Exception as exc:
        print(f"Skipping Covers injury watch ({exc})")
        return {}


def _match_covers_team(canonical, covers_map):
    if not covers_map:
        return []
    c_low = str(canonical).lower().strip()
    best = None
    for k, v in covers_map.items():
        kl = k.lower()
        if kl.startswith(c_low + " ") or kl == c_low:
            if best is None or len(k) < len(best[0]):
                best = (k, v)
    return best[1] if best else []

def export_github_pages_json(results_df, target_date=None, data_dir="../docs/data"):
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
    inj_map = _fetch_covers_injuries("https://www.covers.com/sport/basketball/ncaab/injuries")
    for r in records:
        r["away_injuries"] = _match_covers_team(r.get("away_name", ""), inj_map)
        r["home_injuries"] = _match_covers_team(r.get("home_name", ""), inj_map)
    payload = {
        "slate_date": slate_date,
        "updated_at": now_pt.strftime("%Y-%m-%d %I:%M %p %Z"),
        "games": records,
    }

    latest_path = os.path.join(data_dir, "latest.json")
    with open(latest_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(f"Exported {len(records)} CBB games to {latest_path}.")
    return latest_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run daily CBB spread predictions.")
    parser.add_argument("--date", default=None, help="Target date (YYYY-MM-DD). Defaults to today (Pacific).")
    parser.add_argument("--model", default=None, help="Optional path to saved EnsembleModel pickle (auto-selects early vs full by date if omitted).")
    parser.add_argument("--output", default="cbb_predictions.csv", help="Output CSV path.")
    parser.add_argument("--json-dir", default="../docs/data", help="Directory for GitHub Pages JSON output.")
    parser.add_argument("--sheet-id", default=None, help="Google Sheet ID (or set GOOGLE_SHEET_ID env var).")
    parser.add_argument("--sheet-name", default="CBB Model Predictions", help="Google Sheet title if no ID provided.")
    parser.add_argument("--no-sheets", action="store_true", help="Skip Google Sheets upload.")
    args = parser.parse_args()

    preds_df = predict_games(
        target_date=args.date, model_path=args.model, output_csv=args.output
    )
    print(f"\nPredictions for {args.date or 'today (PT)'} ({len(preds_df)} games):")
    if not preds_df.empty:
        print(preds_df.to_string(index=False))
    if args.json_dir:
        export_github_pages_json(preds_df, target_date=args.date, data_dir=args.json_dir)
    if not args.no_sheets:
        upload_to_google_sheets(
            preds_df, sheet_id=args.sheet_id, sheet_name=args.sheet_name
        )
