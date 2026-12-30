import argparse
import json
import os
import re
from datetime import datetime
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

import cfb_data_layer as cdl
import cfb_model_builder as cmb
from cfb_model_builder import EnsembleModel  # noqa: F401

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
    for col in ("f_plus", "fei", "sf_plus", "team_rankings_rating", "strength_of_schedule"):
        if col in flipped.columns:
            flipped[col] = -df[col].values
    swap_neg_pairs = (
        ("home_of_vs_away_df", "away_of_vs_home_df"),
        ("home_points_per_play", "away_points_per_play"),
        ("home_yards_per_play", "away_yards_per_play"),
        ("home_yards_per_rush", "away_yards_per_rush"),
        ("home_yards_per_pass", "away_yards_per_pass"),
        ("home_sacked_percentage", "away_sacked_percentage"),
        ("home_turnovers", "away_turnovers"),
    )
    for h_col, a_col in swap_neg_pairs:
        if h_col in flipped.columns and a_col in flipped.columns:
            flipped[h_col], flipped[a_col] = -df[a_col].values, -df[h_col].values
    return flipped


def predict_week(start_date=None, end_date=None, output_csv="cfb_predictions.csv", force_full=None):
    now_pt = datetime.now(PACIFIC_TZ)
    ref_date = pd.Timestamp(now_pt.date()) if start_date is None else pd.to_datetime(start_date)

    if start_date is None:
        week_start = ref_date
        week_end = ref_date + pd.DateOffset(days=6)
    else:
        week_start = pd.to_datetime(start_date)
        week_end = pd.to_datetime(end_date) if end_date else week_start + pd.DateOffset(days=6)

    if force_full is not None:
        use_full = force_full
    else:
        use_full = (ref_date.month > 9) or (ref_date.month == 9 and ref_date.day >= 20) or (ref_date.month <= 2)

    model_file = "cfb_full_model.pickle" if use_full else "cfb_model.pickle"
    feature_cols = cmb.FULL_FEATURE_COLUMNS if use_full else cmb.EARLY_FEATURE_COLUMNS
    print(f"Using {'FULL' if use_full else 'EARLY-SEASON'} model ({model_file}) for {week_start.date()} to {week_end.date()}")

    cfb_model = cmb.import_cfb_model(file_name=model_file)
    cfb_data = cdl.CfbDataLayer()

    data = cfb_data.create_dataframe(week_start, week_end)
    if data.empty:
        print(f"No upcoming FBS games found for {week_start.date()} to {week_end.date()}.")
        empty_df = pd.DataFrame(
            columns=["date", "away_name", "home_name", "neutral", "spread", "prediction", "difference"]
        )
        empty_df.to_csv(output_csv, index=False)
        return empty_df

    model_data = data.copy()
    model_data["neutral"] = np.where(model_data["neutral"] == 1, 1, 0)
    game_features = model_data[feature_cols].to_numpy()

    ensemble_preds = create_ensemble_fit_table(cfb_model.model_list, game_features)
    cal_slope = getattr(cfb_model, 'cal_slope', 1.0)
    cal_intercept = getattr(cfb_model, 'cal_intercept', 0.0)
    predictions = cal_slope * np.dot(ensemble_preds, cfb_model.weights) + cal_intercept

    # Exact neutral-site symmetry: average (A vs B) and -(B vs A) so designated home/away order cannot bias margin
    neutral_mask = model_data["neutral"].to_numpy() == 1
    if np.any(neutral_mask):
        flipped_df = _flip_neutral_features(model_data.loc[neutral_mask])
        flipped_preds = create_ensemble_fit_table(cfb_model.model_list, flipped_df[feature_cols].to_numpy())
        rev_predictions = cal_slope * np.dot(flipped_preds, cfb_model.weights) + cal_intercept
        predictions[neutral_mask] = 0.5 * (predictions[neutral_mask] - rev_predictions)

    results = data[["date", "away_name", "home_name", "neutral", "spread"]].copy()
    results["prediction"] = np.round(predictions, 2)

    def _is_bowl_date(d_str):
        s = str(d_str or "").strip()
        if s.startswith("Jan"):
            return 1
        if s.startswith("Dec"):
            try:
                return 1 if int(s.split()[1]) >= 13 else 0
            except Exception:
                return 0
        return 0

    results["is_bowl"] = [_is_bowl_date(d) for d in results["date"]]
    results["is_cfp"] = data["is_cfp"].fillna(0).astype(int).values if "is_cfp" in data.columns else 0

    # Empirical starting-QB-out adjustment (2024-2025 FBS study, n=220: +4.5 pts for TR>0, +1.5 pts for TR<=0).
    # Unified across Gridiron & Wine injury reports and Covers Bowl Opt-Out Tracker (no double-counting).
    gw_map = _fetch_gridiron_injuries()
    bowl_opt_map = _fetch_covers_bowl_opt_outs() if any(results["is_bowl"]) else {}
    leaders_map = _fetch_espn_cfb_passing_leaders(cfb_data, week_start, week_end) if (gw_map or bowl_opt_map) else {}
    tr_z = getattr(cfb_data, "_last_tr_rating", {})
    qb_adjs, qb_notes = [], []
    opt_adjs, opt_notes = [], []
    for _, row in results.iterrows():
        an, hn = row["away_name"], row["home_name"]
        is_bowl_row = int(row["is_bowl"]) == 1
        a_bowl = _match_bowl_opt_team(an, bowl_opt_map) if is_bowl_row else None
        h_bowl = _match_bowl_opt_team(hn, bowl_opt_map) if is_bowl_row else None

        a_qb, h_qb = leaders_map.get((an, hn), ("", ""))
        a_out_gw = _is_cfb_starter_qb_out(a_qb, _match_covers_team(an, gw_map))
        h_out_gw = _is_cfb_starter_qb_out(h_qb, _match_covers_team(hn, gw_map))
        a_out_bowl, a_bowl_qb = _is_bowl_starter_qb_out(a_qb, a_bowl)
        h_out_bowl, h_bowl_qb = _is_bowl_starter_qb_out(h_qb, h_bowl)
        a_out = a_out_gw or a_out_bowl
        h_out = h_out_gw or h_out_bowl
        a_qb_lbl = a_qb or a_bowl_qb or "Starter"
        h_qb_lbl = h_qb or h_bowl_qb or "Starter"

        adj = 0.0
        parts = []
        if a_out:
            pen = 4.5 if tr_z.get(an, 0.0) > 0.0 else 1.5
            adj += pen
            parts.append(f"{an} QB {a_qb_lbl} Out")
        if h_out:
            pen = 4.5 if tr_z.get(hn, 0.0) > 0.0 else 1.5
            adj -= pen
            parts.append(f"{hn} QB {h_qb_lbl} Out")
        qb_adjs.append(round(adj, 2))
        qb_notes.append(" · ".join(parts))

        # Bowl non-QB lost-snaps & head-coach departure adjustment (0.90 pts / 1,000 non-QB snaps + 2.0 pts / HC out, capped +/-7.0)
        opt_adj = 0.0
        opt_note = ""
        if is_bowl_row and (a_bowl or h_bowl):
            a_sn = a_bowl["non_qb_snaps"] if a_bowl else 0
            h_sn = h_bowl["non_qb_snaps"] if h_bowl else 0
            a_hc = int(a_bowl["hc_out"]) if a_bowl else 0
            h_hc = int(h_bowl["hc_out"]) if h_bowl else 0
            raw_opt = 0.90 * ((a_sn - h_sn) / 1000.0) + 2.0 * (a_hc - h_hc)
            opt_adj = round(max(-7.0, min(7.0, raw_opt)), 2)
            if abs(opt_adj) >= 0.25 or a_sn > 0 or h_sn > 0 or a_hc or h_hc:
                a_desc = f"{an} {a_sn:,} sn" + (" + HC" if a_hc else "")
                h_desc = f"{hn} {h_sn:,} sn" + (" + HC" if h_hc else "")
                opt_note = f"Out/Portal: {a_desc} · {h_desc}"
        opt_adjs.append(opt_adj)
        opt_notes.append(opt_note)

    results["qb_out_adj"] = qb_adjs
    results["qb_out_note"] = qb_notes
    results["bowl_opt_out_adj"] = opt_adjs
    results["bowl_opt_out_note"] = opt_notes

    # Backyard-only semi-home adjustment on neutral-site/bowl games (<=150 mi vs >=300 mi, capped +/-1.25 pts)
    game_venues = getattr(cfb_data, "_last_game_venues", {})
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
    results["prediction"] = np.round(
        results["prediction"]
        + results["qb_out_adj"]
        + results["bowl_opt_out_adj"]
        + np.asarray(semi_adjs, dtype=float),
        2,
    )
    results["difference"] = np.round(results["prediction"] - results["spread"], 2)
    game_times = getattr(cfb_data, "_last_game_times", {})
    results["start_time_utc"] = [
        game_times.get((str(a), str(h)), ("", ""))[0]
        for a, h in zip(results["away_name"], results["home_name"])
    ]
    results["start_time_pt"] = [
        game_times.get((str(a), str(h)), ("", ""))[1]
        for a, h in zip(results["away_name"], results["home_name"])
    ]

    # Preserve first-seen open_spread from existing docs/data/cfb/latest.json to track bowl opt-out/portal line moves
    open_spread_map = {}
    latest_json_path = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "docs", "data", "cfb", "latest.json"))
    if os.path.exists(latest_json_path):
        try:
            with open(latest_json_path, "r", encoding="utf-8") as f:
                prev_payload = json.load(f)
            for pg in prev_payload.get("games", []):
                key = (str(pg.get("date", "")), str(pg.get("away_name", "")), str(pg.get("home_name", "")))
                osp = pg.get("open_spread") if pg.get("open_spread") is not None else pg.get("spread")
                if osp is not None:
                    open_spread_map[key] = float(osp)
        except Exception:
            pass

    open_spreads, spread_moves = [], []
    for _, row in results.iterrows():
        key = (str(row["date"]), str(row["away_name"]), str(row["home_name"]))
        sp = None if pd.isna(row["spread"]) else float(row["spread"])
        osp = open_spread_map.get(key, sp)
        open_spreads.append(osp)
        spread_moves.append(round(sp - osp, 2) if (sp is not None and osp is not None) else None)
    results["open_spread"] = open_spreads
    results["spread_move"] = spread_moves

    try:
        import sys
        tracking_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tracking"))
        if tracking_dir not in sys.path:
            sys.path.insert(0, tracking_dir)
        from pit_logger import append_pit_features

        pit_df = model_data[["date", "away_name", "home_name", "neutral", "spread"] + [c for c in cmb.FULL_FEATURE_COLUMNS if c in model_data.columns and c != "neutral"]].copy()
        pit_df["is_bowl"] = results["is_bowl"].values
        pit_df["is_cfp"] = results["is_cfp"].values
        pit_df["open_spread"] = results["open_spread"].values
        pit_df["spread_move"] = results["spread_move"].values
        pit_df["away_out_count"] = [len(_match_covers_team(an, gw_map)) for an in results["away_name"]]
        pit_df["home_out_count"] = [len(_match_covers_team(hn, gw_map)) for hn in results["home_name"]]
        pit_df["qb_out_adj"] = results["qb_out_adj"].values
        pit_df["bowl_opt_out_adj"] = results["bowl_opt_out_adj"].values
        pit_df["prediction"] = results["prediction"].values
        pit_df["difference"] = results["difference"].values
        pit_df = pit_df.drop_duplicates(subset=["away_name", "home_name"])
        append_pit_features("cfb", pit_df, slate_date=ref_date.strftime("%Y-%m-%d"))
    except Exception as exc:
        print(f"[WARN] Could not log CFB PIT features: {exc}")

    results = results.drop_duplicates(subset=["away_name", "home_name"]).sort_values(["date", "away_name"])
    results.to_csv(output_csv, index=False)
    return results


def _fetch_espn_cfb_passing_leaders(cfb_data, start_date, end_date):
    """Return {(away_name, home_name): (away_passing_leader, home_passing_leader)} from ESPN summaries (best-effort)."""
    try:
        from concurrent.futures import ThreadPoolExecutor, as_completed
        days = pd.date_range(pd.to_datetime(start_date).normalize(), pd.to_datetime(end_date).normalize(), freq="D")
        games = []
        with ThreadPoolExecutor(max_workers=8) as pool:
            for f in as_completed([pool.submit(cfb_data._fetch_espn_scoreboard_day, d) for d in days]):
                games.extend(f.result())
        seen = {}
        for g in games:
            if not g.get("completed") and g.get("game_id"):
                seen[g["game_id"]] = g

        def _fetch_one(g):
            r = cfb_data.session.get(f"{cdl.ESPN_CFB_BASE_URL}/summary", params={"event": g["game_id"]}, timeout=10)
            r.raise_for_status()
            a_qb, h_qb = "", ""
            for tm in r.json().get("leaders", []):
                tid = str(tm.get("team", {}).get("id", ""))
                pl = [l for l in tm.get("leaders", []) if l.get("name") == "passingYards"]
                nm = pl[0]["leaders"][0].get("athlete", {}).get("displayName", "") if pl and pl[0].get("leaders") else ""
                if tid == g["away_id"]:
                    a_qb = nm
                elif tid == g["home_id"]:
                    h_qb = nm
            an = cfb_data.normalize_team_name(pd.Series([g["away_name"]])).iloc[0]
            hn = cfb_data.normalize_team_name(pd.Series([g["home_name"]])).iloc[0]
            return (an, hn), (a_qb, h_qb)

        out = {}
        with ThreadPoolExecutor(max_workers=10) as pool:
            for f in as_completed([pool.submit(_fetch_one, g) for g in seen.values()]):
                try:
                    k, v = f.result()
                    out[k] = v
                except Exception:
                    continue
        return out
    except Exception as exc:
        print(f"Skipping ESPN CFB passing leaders ({exc})")
        return {}


def _is_cfb_starter_qb_out(qb_name, team_injuries):
    """Check if ESPN's season passing leader matches a (QB, Out/Doubtful) entry in official availability reports."""
    if not qb_name or not team_injuries:
        return False
    import re
    clean = lambda s: re.sub(r"\b(jr|sr|ii|iii|iv)\.?(?=\s|$)", "", str(s).lower()).strip()
    q_clean = clean(qb_name)
    q_tokens = q_clean.split()
    q_last = q_tokens[-1] if q_tokens else ""
    if not q_last:
        return False
    for entry in team_injuries:
        if "(QB, Out)" not in entry and "(QB, Doubtful)" not in entry:
            continue
        p_name = clean(entry.split("(")[0])
        p_tokens = p_name.split()
        if p_name == q_clean or (p_tokens and p_tokens[-1] == q_last):
            return True
    return False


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


def _fetch_gridiron_injuries(url="https://gridironandwine.com/ncaaf/players/injury-report/", max_per_team=4):
    """Fetch official conference Out/Doubtful availability reports from Gridiron & Wine (best-effort)."""
    try:
        import re
        import requests
        from bs4 import BeautifulSoup
        hdr = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"}
        resp = requests.get(url, headers=hdr, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "lxml")
        parsed = {}
        for side in soup.select("div.gwl-side"):
            tm_el = side.select_one(".gwl-tm a") or side.select_one(".gwl-tm")
            if not tm_el:
                continue
            team_name = " ".join(tm_el.get_text(" ", strip=True).split())
            if not team_name:
                continue
            items = []
            for sub in side.select("div.gwl-sub"):
                st_el = sub.select_one(".gwl-st")
                if not st_el:
                    continue
                st_txt = st_el.get_text(strip=True)
                if st_txt not in ("Out", "Doubtful"):
                    continue
                # Extract each "PlayerName <span class='gwl-dim'>POS</span>" pair
                for dim in sub.select("span.gwl-dim"):
                    pos = dim.get_text(strip=True)
                    if not pos or pos.startswith("+"):
                        continue
                    prev = dim.previous_sibling
                    raw_name = str(prev) if prev else ""
                    player = re.sub(r"^[\s,]+|[\s,]+$", "", raw_name)
                    if player:
                        prio = (0 if pos == "QB" else 1, 0 if st_txt == "Out" else 1)
                        items.append((prio, f"{player} ({pos}, {st_txt})"))
            if items:
                items.sort(key=lambda x: x[0])
                parsed[team_name] = [x[1] for x in items[:max_per_team]]
        return parsed
    except Exception as exc:
        print(f"Skipping Gridiron & Wine injury watch ({exc})")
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


_BOWL_OPT_ALIASES = {
    "brigham young": "byu",
    "miami (fl)": "miami",
    "miami fl": "miami",
    "pitt": "pittsburgh",
    "florida atlantic": "fau",
    "middle tennessee state": "middle tennessee",
    "southern california": "usc",
    "louisiana state": "lsu",
    "southern methodist": "smu",
    "texas christian": "tcu",
    "north carolina state": "nc state",
    "mississippi": "ole miss",
    "central florida": "ucf",
    "nevada-las vegas": "unlv",
    "texas-san antonio": "utsa",
    "texas-el paso": "utep",
    "connecticut": "uconn",
    "massachusetts": "umass",
    "louisiana-lafayette": "louisiana",
    "appalachian state": "app state",
}


def _norm_bowl_team(name):
    s = re.sub(r"\s+", " ", str(name or "").strip().lower())
    return _BOWL_OPT_ALIASES.get(s, s)


def _fetch_covers_bowl_opt_outs(url="https://www.covers.com/ncaaf/bowl-game-opt-out-tracker"):
    """Scrape Covers Bowl Opt-Out Tracker for per-team lost non-QB snaps, QB out, and HC out (best-effort)."""
    try:
        import requests
        from bs4 import BeautifulSoup
        hdr = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0.0.0 Safari/537.36"}
        resp = requests.get(url, headers=hdr, timeout=15)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "lxml")

        parsed = {}
        for tb in soup.find_all("table"):
            prev_h = tb.find_previous(["h2", "h3", "h4"])
            heading = prev_h.get_text(" ", strip=True) if prev_h else ""
            m = re.match(r"^(.+?)\s+opt-outs,\s+injuries\s+&\s+transfers", heading, re.I)
            if not m:
                continue
            team_key = _norm_bowl_team(m.group(1))
            non_qb_snaps = 0
            out_qbs = []
            hc_out = False
            n_out = 0

            for tr in tb.find_all("tr")[1:]:
                cols = [td.get_text(" ", strip=True) for td in tr.find_all(["th", "td"])]
                if len(cols) < 3:
                    continue
                name_pos, status, snaps_raw = cols[0], cols[1], cols[2]
                notes_low = cols[3].lower() if len(cols) > 3 else ""
                st_low = status.lower()
                if "will play" in st_low or "returning" in st_low or "expected to play" in st_low:
                    continue
                # Skip stale early-season injuries (out since Week 1-9): already baked into regular-season ratings.
                wk_m = re.search(r"hasn'?t\s+played\s+since\s+week\s+(\d+)", notes_low)
                if wk_m and int(wk_m.group(1)) <= 9:
                    continue
                is_questionable = "questionable" in st_low
                parts = [p.strip() for p in name_pos.rsplit(",", 1)]
                pname = parts[0]
                pos = parts[1].upper() if len(parts) > 1 else ""
                sm = re.search(r"(\d[\d,]*)", snaps_raw)
                snaps = int(sm.group(1).replace(",", "")) if sm else 0
                n_out += 1
                if pos == "HC":
                    if "coaching through" not in notes_low:
                        hc_out = True
                elif pos in ("OC", "DC"):
                    continue
                elif pos == "QB":
                    if snaps >= 150 and not is_questionable:
                        out_qbs.append((pname, snaps))
                else:
                    non_qb_snaps += int(round(0.5 * snaps)) if is_questionable else snaps

            out_qbs.sort(key=lambda x: x[1], reverse=True)
            parsed[team_key] = {
                "non_qb_snaps": non_qb_snaps,
                "out_qbs": out_qbs,
                "hc_out": hc_out,
                "n_out": n_out,
            }
        print(f"Loaded Covers bowl opt-out tracker for {len(parsed)} teams.")
        return parsed
    except Exception as exc:
        print(f"Skipping Covers bowl opt-out tracker ({exc})")
        return {}


def _is_bowl_starter_qb_out(espn_qb_name, bowl_info):
    """Confirm a Covers bowl QB opt-out is the team's starting QB (ESPN passing leader, or >=350 snaps fallback)."""
    if not bowl_info or not bowl_info.get("out_qbs"):
        return False, ""
    out_qbs = bowl_info["out_qbs"]
    if espn_qb_name:
        def _clean(s):
            s = re.sub(r"\b(jr|sr|ii|iii|iv)\b\.?", "", str(s).lower())
            return re.sub(r"[^a-z\s]", "", s).split()
        q_toks = _clean(espn_qb_name)
        if q_toks:
            for pname, _ in out_qbs:
                p_toks = _clean(pname)
                if not p_toks:
                    continue
                if p_toks[-1] == q_toks[-1] and (len(p_toks) == 1 or len(q_toks) == 1 or p_toks[0][0] == q_toks[0][0]):
                    return True, pname
        return False, ""
    # Fallback only when ESPN has no passing leader for the team
    top_name, top_snaps = out_qbs[0]
    return (True, top_name) if top_snaps >= 350 else (False, "")


def _match_bowl_opt_team(canonical, opt_map):
    if not opt_map:
        return None
    key = _norm_bowl_team(canonical)
    if key in opt_map:
        return opt_map[key]
    # Also try stripped parentheses (e.g. "Miami (OH)" stays distinct from "Miami")
    alt = re.sub(r"[().]", "", key).strip()
    return opt_map.get(alt)

def export_github_pages_json(results_df, target_date=None, data_dir="../docs/data/cfb"):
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
    gw_map = _fetch_gridiron_injuries()
    covers_map = _fetch_covers_injuries("https://www.covers.com/sport/football/ncaaf/injuries")
    for r in records:
        away_nm, home_nm = r.get("away_name", ""), r.get("home_name", "")
        r["away_injuries"] = _match_covers_team(away_nm, gw_map) or _match_covers_team(away_nm, covers_map)
        r["home_injuries"] = _match_covers_team(home_nm, gw_map) or _match_covers_team(home_nm, covers_map)
    payload = {
        "slate_date": slate_date,
        "updated_at": now_pt.strftime("%Y-%m-%d %I:%M %p %Z"),
        "games": records,
    }

    latest_path = os.path.join(data_dir, "latest.json")
    with open(latest_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    print(f"Exported {len(records)} CFB games to {latest_path}.")
    return latest_path


def upload_to_google_sheets(results_df, sheet_id=None, sheet_name="CFB Model Predictions", worksheet_name="This Week's Predictions"):
    sa_json = os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON")
    key_path = os.path.join(os.path.dirname(os.getcwd()), "google.json")
    if not sa_json and not os.path.exists(key_path):
        print("Skipping Google Sheets upload (no service account credentials found).")
        return False

    import gspread

    client = gspread.service_account_from_dict(json.loads(sa_json)) if sa_json else gspread.service_account(filename=key_path)
    target_sheet_id = sheet_id or os.getenv("CFB_GOOGLE_SHEET_ID")
    spreadsheet = client.open_by_key(target_sheet_id) if target_sheet_id else client.open(sheet_name)

    try:
        ws = spreadsheet.worksheet(worksheet_name)
    except gspread.WorksheetNotFound:
        ws = spreadsheet.add_worksheet(title=worksheet_name, rows=150, cols=10)

    updated_ts = datetime.now(PACIFIC_TZ).strftime("%Y-%m-%d %I:%M %p %Z")
    headers = ["Date", "Away Team", "Home Team", "Neutral Site", "Vegas Spread (+ = Home Fav)", "Model Prediction (+ = Home Fav)", "Edge (Pred - Spread)"]
    sheet_cols = ["date", "away_name", "home_name", "neutral", "spread", "prediction", "difference"]
    clean_df = results_df[sheet_cols].copy().fillna("")
    rows = [[f"Last Updated: {updated_ts}", "", "", "", "", "", ""], headers] + clean_df.values.tolist()
    ws.clear()
    ws.update(range_name="A1", values=rows)
    print(f"Uploaded {len(clean_df)} games to Google Sheet '{spreadsheet.title}'.")
    return True


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run daily CFB spread predictions (upcoming 7-day slate).")
    parser.add_argument("--start-date", default=None, help="Start date (YYYY-MM-DD). Defaults to today (PT).")
    parser.add_argument("--end-date", default=None, help="End date (YYYY-MM-DD). Defaults to start + 6 days.")
    parser.add_argument("--output", default="cfb_predictions.csv", help="Output CSV path.")
    parser.add_argument("--json-dir", default="../docs/data/cfb", help="Directory for GitHub Pages JSON output.")
    parser.add_argument("--no-sheets", action="store_true", help="Skip Google Sheets upload.")
    args = parser.parse_args()

    preds_df = predict_week(start_date=args.start_date, end_date=args.end_date, output_csv=args.output)
    print(f"\nCFB Predictions ({len(preds_df)} games):")
    if not preds_df.empty:
        print(preds_df.to_string(index=False))
    if args.json_dir:
        export_github_pages_json(preds_df, target_date=args.start_date, data_dir=args.json_dir)
    if not args.no_sheets:
        upload_to_google_sheets(preds_df)
