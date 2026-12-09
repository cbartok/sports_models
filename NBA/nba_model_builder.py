"""
NBA Hybrid Spread Model Builder ("Option A+"):
  - Season-grouped RandomizedSearchCV (GroupKFold by year)
  - Truncated MAE (cap = 22.0 pts) + Pseudo-Huber loss for XGBoost
  - EM-BMA Ensemble (LASSO + Random Forest + XGBoost + Nystroem SVR)
  - Builds both Early-Season (Oct - Nov 15, prior-heavy + player talent)
    and Full-Season (Nov 16 - Playoffs) ensembles.
"""

import argparse
import os
import pickle
from collections import namedtuple

import numpy as np
import pandas as pd
import xgboost as xgb
from scipy.special import logsumexp
from scipy.stats import loguniform, randint, uniform
from sklearn import ensemble, linear_model, svm
from sklearn.kernel_approximation import Nystroem
from sklearn.metrics import make_scorer, mean_absolute_error, root_mean_squared_error
from sklearn.model_selection import GroupKFold, RandomizedSearchCV
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

import nba_data_layer as ndl

EnsembleModel = namedtuple(
    "EnsembleModel",
    ["weights", "model_list", "cal_slope", "cal_intercept", "feature_columns"],
    defaults=(1.0, 0.0, None),
)

EARLY_FEATURE_COLUMNS = [
    "is_playoffs",
    "altitude_hca",
    "home_b2b",
    "away_b2b",
    "home_3in4",
    "away_3in4",
    "rest_diff",
    "net_rating_diff",
    "net_talent_diff",
    "playoff_talent_interaction",
    "net_avail_delta_diff",
    "home_off_delta",
    "home_def_delta",
    "away_off_delta",
    "away_def_delta",
    "usg_gap_diff",
]

FULL_FEATURE_COLUMNS = [
    "is_playoffs",
    "altitude_hca",
    "home_b2b",
    "away_b2b",
    "home_3in4",
    "away_3in4",
    "rest_diff",
    "home_off_vs_away_def",
    "away_off_vs_home_def",
    "net_rating_diff",
    "recent_net_rating_diff",
    "sos_diff",
    "expected_pace",
    "net_talent_diff",
    "playoff_talent_interaction",
    "net_avail_delta_diff",
    "home_off_delta",
    "home_def_delta",
    "away_off_delta",
    "away_def_delta",
    "usg_gap_diff",
    "efg_matchup_diff",
    "tov_matchup_diff",
    "orb_matchup_diff",
    "ftr_matchup_diff",
    "three_par_matchup_diff",
]


def truncated_mae(y_true, y_pred, cap=22.0):
    """Truncated MAE loss for NBA: caps absolute errors above `cap` pts so garbage-time blowouts don't dominate."""
    diff = np.minimum(np.abs(np.asarray(y_true) - np.asarray(y_pred)), cap)
    return float(np.mean(diff))


def fit_bma_weights(val_preds_matrix, y_val, cap=22.0, max_iter=500, tol=1e-7):
    """Estimate Bayesian Model Averaging (BMA) ensemble weights via EM (Raftery et al., 2005)."""
    F = np.asarray(val_preds_matrix, dtype=float)
    y = np.asarray(y_val, dtype=float).reshape(-1, 1)
    n_samples, n_models = F.shape
    residuals = np.clip(y - F, -cap, cap) if cap is not None else (y - F)
    sq_err = residuals ** 2

    weights = np.full(n_models, 1.0 / n_models)
    sigma2 = float(np.mean(sq_err))

    for _ in range(max_iter):
        log_w = np.log(np.maximum(weights, 1e-15))
        log_lik = -0.5 * (np.log(2.0 * np.pi * sigma2) + sq_err / sigma2)
        log_joint = log_lik + log_w
        z = np.exp(log_joint - logsumexp(log_joint, axis=1, keepdims=True))

        new_weights = np.mean(z, axis=0)
        new_weights /= np.sum(new_weights)
        new_sigma2 = float(np.sum(z * sq_err) / n_samples)

        if np.max(np.abs(new_weights - weights)) < tol and abs(new_sigma2 - sigma2) < tol:
            weights, sigma2 = new_weights, new_sigma2
            break
        weights, sigma2 = new_weights, new_sigma2

    return weights, float(np.sqrt(sigma2))


def evaluate_predictions(y_true, y_pred, spreads=None, label="", cap=22.0):
    metrics = {
        "model": label,
        f"trunc_mae_{int(cap)}": truncated_mae(y_true, y_pred, cap=cap),
        "mae": mean_absolute_error(y_true, y_pred),
        "rmse": root_mean_squared_error(y_true, y_pred),
    }
    if spreads is not None:
        mask = pd.notna(spreads) & (y_true != spreads) & (y_pred != spreads)
        if np.any(mask):
            metrics["ats_win_pct"] = float(
                np.mean((y_pred[mask] > spreads[mask]) == (y_true[mask] > spreads[mask])) * 100.0
            )
            metrics["ats_games"] = int(np.sum(mask))
    return metrics


class _NbaUnpickler(pickle.Unpickler):
    def find_class(self, module, name):
        if name == "EnsembleModel":
            return EnsembleModel
        return super().find_class(module, name)


def import_nba_model(folder_path=None, file_name="nba_model.pickle"):
    path = file_name if folder_path is None else os.path.join(folder_path, file_name)
    with open(path, "rb") as f:
        return _NbaUnpickler(f).load()


def save_nba_model(model, folder_path=None, file_name="nba_model.pickle"):
    path = file_name if folder_path is None else os.path.join(folder_path, file_name)
    with open(path, "wb") as f:
        pickle.dump(model, f)
    return path


class NbaModelBuilder:
    def __init__(
        self,
        data_path="historical_nba_data.csv",
        feature_columns=None,
        val_year=None,
        test_year=None,
        trunc_cap=22.0,
        drop_first_season=True,
        random_state=42,
    ):
        self.data_path = data_path
        self.feature_columns = feature_columns or FULL_FEATURE_COLUMNS
        self.trunc_cap = trunc_cap
        self.random_state = random_state
        self.scorer = make_scorer(truncated_mae, greater_is_better=False, cap=self.trunc_cap)

        df = pd.read_csv(self.data_path)
        years = sorted(df["year"].unique())
        # Drop the burn-in first season so every training season has multi-year player priors
        if drop_first_season and len(years) >= 4:
            years = years[1:]
            df = df[df["year"].isin(years)].reset_index(drop=True)

        if len(years) < 3:
            raise ValueError("Need at least 3 seasons for train / validation / test split.")

        self.test_year = test_year if test_year is not None else years[-1]
        self.val_year = val_year if val_year is not None else years[-2]
        self.train_years = [y for y in years if y < self.val_year]

        self.df = df
        self.train_df = df[df["year"].isin(self.train_years)].reset_index(drop=True)
        self.val_df = df[df["year"] == self.val_year].reset_index(drop=True)
        self.test_df = df[df["year"] == self.test_year].reset_index(drop=True)

        self.X_train = self.train_df[self.feature_columns].to_numpy()
        self.y_train = self.train_df["result"].to_numpy()
        self.groups_train = self.train_df["year"].to_numpy()

        self.X_val = self.val_df[self.feature_columns].to_numpy()
        self.y_val = self.val_df["result"].to_numpy()

        self.X_test = self.test_df[self.feature_columns].to_numpy()
        self.y_test = self.test_df["result"].to_numpy()
        self.close_test = self.test_df["close"].to_numpy() if "close" in self.test_df else None

    def _get_cv(self):
        return GroupKFold(n_splits=min(len(self.train_years), 5))

    def tune_lasso(self, n_iter=25):
        pipe = Pipeline([
            ("scaler", StandardScaler()),
            ("model", linear_model.Lasso(max_iter=5000, random_state=self.random_state)),
        ])
        search = RandomizedSearchCV(
            pipe,
            param_distributions={"model__alpha": loguniform(1e-4, 1.0)},
            n_iter=n_iter,
            scoring=self.scorer,
            cv=self._get_cv(),
            n_jobs=-1,
            random_state=self.random_state,
        )
        search.fit(self.X_train, self.y_train, groups=self.groups_train)
        return search.best_estimator_, search.best_params_, -search.best_score_

    def tune_random_forest(self, n_iter=8):
        rf = ensemble.RandomForestRegressor(random_state=self.random_state, n_jobs=1)
        param_dist = {
            "n_estimators": randint(120, 240),
            "max_depth": [5, 7, 9, 12],
            "min_samples_split": randint(8, 40),
            "min_samples_leaf": randint(5, 30),
            "max_features": ["sqrt", "log2"],
        }
        search = RandomizedSearchCV(
            rf,
            param_distributions=param_dist,
            n_iter=n_iter,
            scoring=self.scorer,
            cv=self._get_cv(),
            n_jobs=-1,
            random_state=self.random_state,
        )
        search.fit(self.X_train, self.y_train, groups=self.groups_train)
        return search.best_estimator_, search.best_params_, -search.best_score_

    def tune_xgboost(self, n_iter=18):
        model = xgb.XGBRegressor(
            objective="reg:pseudohubererror",
            tree_method="hist",
            random_state=self.random_state,
            n_jobs=1,
        )
        param_dist = {
            "n_estimators": randint(100, 450),
            "learning_rate": loguniform(0.01, 0.12),
            "max_depth": randint(2, 6),
            "subsample": uniform(0.6, 0.4),
            "colsample_bytree": uniform(0.6, 0.4),
            "min_child_weight": randint(3, 25),
            "reg_alpha": loguniform(1e-3, 10.0),
            "reg_lambda": loguniform(1e-2, 20.0),
            "huber_slope": uniform(9.0, 15.0),
        }
        search = RandomizedSearchCV(
            model,
            param_distributions=param_dist,
            n_iter=n_iter,
            scoring=self.scorer,
            cv=self._get_cv(),
            n_jobs=-1,
            random_state=self.random_state,
        )
        search.fit(self.X_train, self.y_train, groups=self.groups_train)
        return search.best_estimator_, search.best_params_, -search.best_score_

    def tune_svr(self, n_iter=12):
        pipe = Pipeline([
            ("scaler", StandardScaler()),
            ("rbf_map", Nystroem(kernel="rbf", n_components=350, random_state=self.random_state)),
            ("model", svm.LinearSVR(dual="auto", max_iter=5000, random_state=self.random_state)),
        ])
        param_dist = {
            "rbf_map__gamma": loguniform(1e-3, 0.08),
            "model__C": loguniform(0.05, 10.0),
            "model__epsilon": uniform(0.1, 3.0),
        }
        search = RandomizedSearchCV(
            pipe,
            param_distributions=param_dist,
            n_iter=n_iter,
            scoring=self.scorer,
            cv=self._get_cv(),
            n_jobs=-1,
            random_state=self.random_state,
        )
        search.fit(self.X_train, self.y_train, groups=self.groups_train)
        return search.best_estimator_, search.best_params_, -search.best_score_

    def build_ensemble(
        self,
        n_iter_lasso=25,
        n_iter_rf=8,
        n_iter_xgb=18,
        n_iter_svr=12,
        refit_all_data=True,
        save_path="nba_model.pickle",
    ):
        print(
            f"Temporal split -> Train: {self.train_years} ({len(self.train_df)} games) | "
            f"Val (BMA): [{self.val_year}] ({len(self.val_df)} games) | "
            f"Test: [{self.test_year}] ({len(self.test_df)} games)"
        )

        tuned = []
        for name, fn, n_iter in [
            ("LASSO", self.tune_lasso, n_iter_lasso),
            ("RF", self.tune_random_forest, n_iter_rf),
            ("XGB", self.tune_xgboost, n_iter_xgb),
            ("SVR", self.tune_svr, n_iter_svr),
        ]:
            print(f"Tuning {name} ({n_iter} iterations)...")
            est, params, cv_score = fn(n_iter=n_iter)
            print(f"  {name} best CV TruncMAE({int(self.trunc_cap)}): {cv_score:.4f}")
            tuned.append({"name": name, "model": est, "params": params})

        val_preds = np.column_stack([m["model"].predict(self.X_val) for m in tuned])
        weights, bma_sigma = fit_bma_weights(val_preds, self.y_val, cap=self.trunc_cap)
        raw_val_slope, _ = np.polyfit(np.dot(val_preds, weights), self.y_val, 1)
        cal_slope = float(np.clip(raw_val_slope, 1.00, 1.10))
        cal_intercept = 0.0

        print(f"\nEM-BMA Weights (fitted on validation season {self.val_year}):")
        for m, w in zip(tuned, weights):
            print(f"  {m['name']:6s}: {w:.4f}")
        print(f"  Calibration: slope={cal_slope:.4f} (raw={raw_val_slope:.4f}), intercept={cal_intercept:+.4f}, sigma={bma_sigma:.3f}")

        # Print top LASSO feature coefficients for interpretability
        lasso_pipe = tuned[0]["model"]
        coefs = lasso_pipe.named_steps["model"].coef_
        top_feats = sorted(zip(self.feature_columns, coefs), key=lambda x: abs(x[1]), reverse=True)[:10]
        print("\nTop Standardized LASSO Feature Weights:")
        for fname, c in top_feats:
            print(f"  {fname:<22s}: {c:+.3f}")

        test_preds = np.column_stack([m["model"].predict(self.X_test) for m in tuned])
        ensemble_test_pred = cal_slope * np.dot(test_preds, weights) + cal_intercept

        rows = [
            evaluate_predictions(self.y_test, test_preds[:, i], self.close_test, label=m["name"], cap=self.trunc_cap)
            for i, m in enumerate(tuned)
        ]
        rows.append(
            evaluate_predictions(self.y_test, ensemble_test_pred, self.close_test, label="BMA_ENSEMBLE", cap=self.trunc_cap)
        )
        eval_df = pd.DataFrame(rows)
        print(f"\nHeld-out Test Evaluation (Season {self.test_year}):")
        print(eval_df.to_string(index=False))

        # Separate Regular Season vs Playoffs diagnostic on held-out test year
        if "is_playoffs" in self.test_df.columns and (self.test_df["is_playoffs"] == 1).any():
            po_mask = self.test_df["is_playoffs"].to_numpy() == 1
            reg_m = evaluate_predictions(self.y_test[~po_mask], ensemble_test_pred[~po_mask], label="Regular Season", cap=self.trunc_cap)
            po_m = evaluate_predictions(self.y_test[po_mask], ensemble_test_pred[po_mask], label="Playoffs", cap=self.trunc_cap)
            print("\nHeld-out Split (Regular Season vs Playoffs):")
            print(pd.DataFrame([reg_m, po_m]).to_string(index=False))

        model_list = []
        if refit_all_data:
            X_all = self.df[self.feature_columns].to_numpy()
            y_all = self.df["result"].to_numpy()
            print(f"\nRefitting all 4 tuned models on full dataset ({len(self.df)} games)...")
            for m in tuned:
                m["model"].fit(X_all, y_all)
                model_list.append({"name": m["name"], "model": m["model"]})
        else:
            model_list = [{"name": m["name"], "model": m["model"]} for m in tuned]

        ensemble_model = EnsembleModel(
            weights=weights,
            model_list=model_list,
            cal_slope=cal_slope,
            cal_intercept=cal_intercept,
            feature_columns=list(self.feature_columns),
        )
        if save_path:
            save_nba_model(ensemble_model, file_name=save_path)
            print(f"Saved ensemble model to {save_path}")

        return ensemble_model, eval_df


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build NBA Hybrid Spread Ensemble (Option A+).")
    parser.add_argument("--start-year", type=int, default=2019, help="First season ending year to fetch (burn-in prior year)")
    parser.add_argument("--end-year", type=int, default=2026, help="Last completed season ending year to include")
    parser.add_argument("--rebuild-data", action="store_true", help="Rebuild historical_nba_data.csv from NBA game logs")
    parser.add_argument("--data-path", default="historical_nba_data.csv")
    args = parser.parse_args()

    if args.rebuild_data or not os.path.exists(args.data_path):
        dl = ndl.NbaDataLayer()
        seasons = list(range(args.start_year, args.end_year + 1))
        dl.build_historical_dataset(seasons=seasons, output_csv=args.data_path, include_playoffs=True)

    print("\n=== Building Full NBA Hybrid Model (24 features) ===")
    NbaModelBuilder(data_path=args.data_path, feature_columns=FULL_FEATURE_COLUMNS).build_ensemble(
        save_path="nba_model.pickle"
    )

    print("\n=== Building Early-Season NBA Hybrid Model (14 features) ===")
    NbaModelBuilder(data_path=args.data_path, feature_columns=EARLY_FEATURE_COLUMNS).build_ensemble(
        save_path="nba_early_model.pickle"
    )
