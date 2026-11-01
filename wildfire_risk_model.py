"""Train and evaluate a retrospective 24-hour forest-hotspot model.

This consumes an immutable run produced by ``wildfire_risk_gold.py``.  It does
not claim operational forecast readiness: the current Gold source vintages are
retrospective and the FIRMS label settlement time is estimated, not verified.
All artifacts are written below ``data/wildfire_risk_models`` on the project
drive.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (average_precision_score, brier_score_loss,
                             confusion_matrix, f1_score, log_loss,
                             precision_recall_curve, precision_score,
                             recall_score, roc_auc_score)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from wildfire_risk_calibration import SigmoidProbabilityCalibrator


ROOT = Path(__file__).resolve().parent
DATA_ROOT = ROOT / "data" / "wildfire_risk"
MODEL_ROOT = ROOT / "data" / "wildfire_risk_models"
UTC = timezone.utc
KEYS = ["grid_id", "issue_time_utc"]
FEATURE_COLUMNS = [
    "weather_temperature_mean_24h_c", "weather_temperature_max_24h_c",
    "weather_temperature_min_24h_c", "weather_humidity_mean_24h_pct",
    "weather_humidity_min_24h_pct", "weather_precipitation_24h_mm",
    "weather_wind_mean_24h_ms", "weather_wind_max_24h_ms",
    "weather_temperature_mean_7d_c", "weather_humidity_mean_7d_pct",
    "weather_temperature_max_7d_c", "weather_temperature_min_7d_c",
    "weather_humidity_min_7d_pct", "weather_precipitation_7d_sum_mm",
    "weather_wind_mean_7d_ms", "weather_wind_max_7d_ms",
    "detection_count_1d", "detection_count_7d", "neighbor_detection_count_7d",
    "fire_active_days_prev_7d", "season_sin", "season_cos", "forest_fraction",
    "elevation_center_m", "slope_estimate_deg", "center_lon", "center_lat",
]
PARTITION_YEARS = (2022, 2023, 2024, 2025)
SPLIT_VERSION = "temporal_2022_2023_train_2024h1_cal_2024h2_validation_2025_test_v2"
ALERT_BUDGET_FRACTION = 0.05
SEASONAL_BASELINE_ALPHA_ROWS = 10_000
NO_FIRE_HISTORY_COLUMNS = [column for column in FEATURE_COLUMNS if column not in {
    "detection_count_1d", "detection_count_7d", "neighbor_detection_count_7d",
    "fire_active_days_prev_7d",
}]
GOLD_FEATURE_COLUMNS = [column for column in FEATURE_COLUMNS if column not in {"center_lon", "center_lat"}]
FEATURE_READ_COLUMNS = [*KEYS, *GOLD_FEATURE_COLUMNS, "data_status"]


def safe_model_run_id(value: str) -> str:
    reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)),
                *(f"LPT{i}" for i in range(1, 10))}
    if (not isinstance(value, str) or not value or value in {".", ".."}
            or value.endswith((".", " ")) or value.split(".", 1)[0].upper() in reserved
            or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
                   for ch in value)):
        raise ValueError("invalid_model_run_id")
    return value


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def save_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str),
                     encoding="utf-8")
    os.replace(temp, path)


def input_paths(gold_run_id: str) -> tuple[Path, Path, Path, Path]:
    if not gold_run_id or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
                              for ch in gold_run_id):
        raise ValueError("invalid_gold_run_id")
    run_dir = (DATA_ROOT / gold_run_id).resolve()
    if not run_dir.is_relative_to(DATA_ROOT.resolve()):
        raise ValueError("gold_run_path_outside_data_root")
    manifest_path = run_dir / "manifest.json"
    quality_path = run_dir / "quality_report.json"
    feature_dir = run_dir / "gold" / "grid_daily_features"
    label_dir = run_dir / "gold" / "grid_daily_labels"
    if not manifest_path.is_file() or not quality_path.is_file():
        raise FileNotFoundError("gold_run_missing_manifest_or_quality_report")
    return run_dir, manifest_path, quality_path, feature_dir


def validate_gold_run(gold_run_id: str) -> tuple[Path, dict, dict, Path]:
    run_dir, manifest_path, quality_path, feature_dir = input_paths(gold_run_id)
    label_dir = run_dir / "gold" / "grid_daily_labels"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    quality = json.loads(quality_path.read_text(encoding="utf-8"))
    if manifest.get("status") != "complete":
        raise ValueError("gold_run_not_complete")
    if quality.get("actual_grid_day_rows", 0) != quality.get("expected_grid_day_rows", -1):
        raise ValueError("gold_row_count_gate_failed")
    if quality.get("duplicate_grid_day_keys", -1) != 0:
        raise ValueError("gold_duplicate_key_gate_failed")
    if quality.get("unknown_label_rows", -1) != 0:
        raise ValueError("gold_unknown_label_gate_failed")
    if quality.get("target_source_api_coverage_fraction", 0) < 1.0:
        raise ValueError("gold_target_coverage_gate_failed")
    if quality.get("core_feature_completeness", 0) < 1.0:
        raise ValueError("gold_core_feature_gate_failed")
    if quality.get("label_settlement_maturity_verified") is not True:
        # Retrospective modeling is permitted for this study, but must remain
        # explicitly separate from an operational model or published warning.
        if quality.get("estimated_label_settlement_coverage_fraction", 0) < 0.99:
            raise ValueError("gold_label_maturity_estimate_gate_failed")
    for year in PARTITION_YEARS:
        for folder in (feature_dir, label_dir):
            part = folder / f"issue_year={year}" / "part-0.parquet"
            if not part.is_file():
                raise FileNotFoundError(f"gold_partition_missing_{year}_{folder.name}")
    return run_dir, manifest, quality, label_dir


def read_gold(gold_run_id: str) -> tuple[pd.DataFrame, dict[str, str], dict]:
    run_dir, manifest, quality, label_dir = validate_gold_run(gold_run_id)
    feature_dir = run_dir / "gold" / "grid_daily_features"
    grid_path = run_dir / "gold" / "grid_5000m.parquet"
    if not grid_path.is_file():
        raise FileNotFoundError("gold_grid_geometry_missing")
    grid = pd.read_parquet(grid_path, columns=["grid_id", "ix", "iy", "center_lon", "center_lat"])
    if grid.grid_id.duplicated().any():
        raise ValueError("gold_grid_duplicate_id")
    grid["spatial_block"] = (grid.ix.floordiv(5).astype(str) + ":"
                             + grid.iy.floordiv(5).astype(str))

    frames: list[pd.DataFrame] = []
    hashes: dict[str, str] = {
        "manifest.json": sha256_file(run_dir / "manifest.json"),
        "quality_report.json": sha256_file(run_dir / "quality_report.json"),
        "grid_5000m.parquet": sha256_file(grid_path),
    }
    for year in PARTITION_YEARS:
        feature_path = feature_dir / f"issue_year={year}" / "part-0.parquet"
        label_path = label_dir / f"issue_year={year}" / "part-0.parquet"
        features = pd.read_parquet(feature_path, columns=FEATURE_READ_COLUMNS)
        labels = pd.read_parquet(label_path, columns=KEYS + ["label_detection_any", "label_status"])
        if features.duplicated(KEYS).any() or labels.duplicated(KEYS).any():
            raise ValueError(f"gold_partition_duplicate_key_{year}")
        frame = features.merge(labels, on=KEYS, how="inner", validate="one_to_one")
        if len(frame) != len(features) or len(frame) != len(labels):
            raise ValueError(f"gold_feature_label_join_incomplete_{year}")
        frame["issue_time_utc"] = pd.to_datetime(frame.issue_time_utc, utc=True)
        if not frame.issue_time_utc.dt.year.eq(year).all():
            raise ValueError(f"gold_partition_issue_year_mismatch_{year}")
        frame = frame.merge(grid[["grid_id", "ix", "iy", "center_lon", "center_lat", "spatial_block"]],
                            on="grid_id", how="left", validate="many_to_one",
                            suffixes=("", "_grid"))
        if frame.center_lon.isna().any() or frame.center_lat.isna().any():
            raise ValueError(f"gold_grid_join_incomplete_{year}")
        if "data_status" in frame and not frame.data_status.eq("complete_retrospective").all():
            raise ValueError(f"gold_feature_quality_gate_failed_{year}")
        label_values = pd.to_numeric(frame.label_detection_any, errors="coerce")
        if label_values.isna().any() or not label_values.isin([0, 1]).all():
            raise ValueError(f"gold_label_values_invalid_{year}")
        frame["target"] = label_values.astype("int8")
        for column in FEATURE_COLUMNS:
            if column not in frame:
                raise ValueError(f"gold_required_feature_missing_{column}")
            frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float32")
        if frame[FEATURE_COLUMNS].isna().any().any():
            missing = int(frame[FEATURE_COLUMNS].isna().any(axis=1).sum())
            raise ValueError(f"gold_model_feature_nulls_{year}_{missing}")
        frame["label_status"] = frame.label_status.astype("category")
        frame["ix"] = frame.ix.astype("int32")
        frame["iy"] = frame.iy.astype("int32")
        frame["spatial_block"] = frame.spatial_block.astype("category")
        frames.append(frame[[*KEYS, *FEATURE_COLUMNS, "target", "label_status",
                             "ix", "iy", "spatial_block"]])
        hashes[str(feature_path.relative_to(ROOT))] = sha256_file(feature_path)
        hashes[str(label_path.relative_to(ROOT))] = sha256_file(label_path)
    data = pd.concat(frames, ignore_index=True)
    data["spatial_block"] = data.spatial_block.astype("category")
    if data.duplicated(KEYS).any():
        raise ValueError("gold_all_year_duplicate_key")
    return data, hashes, {"manifest": manifest, "quality": quality}


def make_estimator(kind: str, seed: int, train_y: np.ndarray, n_jobs: int):
    positives = int(np.sum(train_y == 1))
    negatives = int(np.sum(train_y == 0))
    if positives < 10 or negatives < positives:
        raise ValueError("training_class_counts_out_of_range")
    if kind == "rf":
        return RandomForestClassifier(
            n_estimators=120, max_depth=12, min_samples_leaf=25, max_samples=0.65,
            max_features=0.8, class_weight="balanced_subsample",
            n_jobs=n_jobs, random_state=seed,
        )
    if kind == "xgb":
        try:
            from xgboost import XGBClassifier
        except ImportError as error:
            raise RuntimeError("xgboost_required_for_xgb_model") from error
        return XGBClassifier(
            n_estimators=220, max_depth=5, learning_rate=0.05,
            subsample=0.8, colsample_bytree=0.8, min_child_weight=20,
            reg_lambda=2.0, scale_pos_weight=negatives / positives,
            objective="binary:logistic", eval_metric="logloss",
            tree_method="hist", n_jobs=n_jobs, random_state=seed,
        )
    if kind == "lr":
        return make_pipeline(
            SimpleImputer(strategy="median"),
            StandardScaler(),
            LogisticRegression(
                class_weight="balanced", max_iter=300, solver="lbfgs",
                random_state=seed, C=1.0,
            ),
        )
    raise ValueError(f"unsupported_model_{kind}")


def choose_f1_threshold(labels: np.ndarray, probabilities: np.ndarray) -> tuple[float, float]:
    precision, recall, thresholds = precision_recall_curve(labels, probabilities)
    if thresholds.size == 0:
        return 0.5, 0.0
    f1_values = (2 * precision[:-1] * recall[:-1]
                 / np.maximum(precision[:-1] + recall[:-1], 1e-12))
    index = int(np.nanargmax(f1_values))
    return float(thresholds[index]), float(f1_values[index])


def choose_alert_threshold(labels: np.ndarray, probabilities: np.ndarray,
                           issue_times: pd.Series | np.ndarray,
                           max_daily_alert_fraction: float = ALERT_BUDGET_FRACTION
                           ) -> tuple[float, dict[str, Any]]:
    """Choose the lowest global score threshold within the mean daily alert budget."""
    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=float)
    issue_dates = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True)).strftime("%Y-%m-%d")
    if (len(labels) == 0 or len(labels) != len(probabilities)
            or len(labels) != len(issue_dates)):
        raise ValueError("alert_threshold_inputs_must_be_nonempty_and_aligned")
    if not 0 < max_daily_alert_fraction <= 1:
        raise ValueError("invalid_daily_alert_budget")
    if not np.isfinite(probabilities).all():
        raise ValueError("alert_threshold_probabilities_must_be_finite")
    unique_scores = np.unique(probabilities)
    day_codes, day_names = pd.factorize(issue_dates, sort=True)
    daily_rows = np.bincount(day_codes, minlength=len(day_names)).astype(float)

    def mean_daily_rate(score: float) -> float:
        alerted_per_day = np.bincount(
            day_codes, weights=(probabilities >= score).astype(np.int8),
            minlength=len(day_names),
        )
        return float(np.mean(alerted_per_day / daily_rows))

    # Mean daily alert rate is monotonic in the threshold. Binary search over
    # observed score values keeps selection deterministic and avoids using test.
    left, right = 0, len(unique_scores) - 1
    selected_index: int | None = None
    while left <= right:
        middle = (left + right) // 2
        if mean_daily_rate(float(unique_scores[middle])) <= max_daily_alert_fraction:
            selected_index = middle
            right = middle - 1
        else:
            left = middle + 1
    threshold = (float(unique_scores[selected_index]) if selected_index is not None
                 else float(np.nextafter(unique_scores[-1], np.inf)))
    predicted = probabilities >= threshold
    daily_alert_rate = mean_daily_rate(threshold)
    selected_positives = int(labels[predicted].sum())
    recall = (float(selected_positives / labels.sum()) if labels.sum() else 0.0)
    useful = bool(predicted.any() and selected_positives > 0)
    return threshold, {
        "status": "selected" if useful else "no_useful_threshold",
        "max_daily_alert_fraction": float(max_daily_alert_fraction),
        "validation_mean_daily_alert_fraction": daily_alert_rate,
        "validation_alert_rows": int(predicted.sum()),
        "validation_selected_positive_rows": selected_positives,
        "validation_recall_at_threshold": recall,
        "validation_days": int(len(day_names)),
        "budget_satisfied": bool(daily_alert_rate <= max_daily_alert_fraction + 1e-12),
        "operational_use_permitted": False,
    }


def calibration_bins(labels: np.ndarray, probabilities: np.ndarray, bins: int = 10) -> list[dict]:
    frame = pd.DataFrame({"y": labels.astype(int), "p": probabilities.astype(float)})
    try:
        frame["bin"] = pd.qcut(frame.p, q=bins, duplicates="drop")
    except ValueError:
        frame["bin"] = pd.cut(frame.p, bins=bins, duplicates="drop")
    grouped = frame.groupby("bin", observed=True, dropna=True)
    return [{"n": int(len(group)), "predicted_mean": float(group.p.mean()),
             "observed_rate": float(group.y.mean()),
             "min_probability": float(group.p.min()), "max_probability": float(group.p.max())}
            for _, group in grouped]


def calibration_slope_intercept(labels: np.ndarray, probabilities: np.ndarray) -> dict:
    if np.unique(labels).size != 2:
        return {"slope": None, "intercept": None}
    calibrator = SigmoidProbabilityCalibrator().fit(probabilities, labels)
    return {"slope": float(calibrator.model.coef_[0][0]),
            "intercept": float(calibrator.model.intercept_[0])}


def top_fraction_recall(labels: np.ndarray, probabilities: np.ndarray,
                        issue_times: pd.Series | np.ndarray,
                        grid_ids: pd.Series | np.ndarray,
                        fraction: float) -> dict[str, Any]:
    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=float)
    dates = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True)).strftime("%Y-%m-%d")
    grid_ids = np.asarray(grid_ids).astype(str)
    if (len(labels) == 0 or len(labels) != len(probabilities)
            or len(labels) != len(dates) or len(labels) != len(grid_ids)):
        raise ValueError("top_fraction_inputs_must_be_nonempty_and_aligned")
    if not 0 < fraction <= 1:
        raise ValueError("invalid_top_fraction")
    day_codes, day_names = pd.factorize(dates, sort=True)
    daily_rows = np.bincount(day_codes, minlength=len(day_names))
    daily_top_k = np.maximum(1, np.ceil(fraction * daily_rows).astype(int))
    # A single lexicographic sort yields day, descending score, then ascending
    # grid ID order and avoids sorting hundreds of small day frames repeatedly.
    order = np.lexsort((grid_ids, -probabilities, day_codes))
    starts = np.cumsum(daily_rows) - daily_rows
    rank_within_day = np.arange(len(order)) - np.repeat(starts, daily_rows)
    selected_rows = rank_within_day < np.repeat(daily_top_k, daily_rows)
    positive_by_day = np.bincount(day_codes, weights=labels, minlength=len(day_names))
    positives = int(labels.sum())
    recovered = int(labels[order][selected_rows].sum())
    selected = int(daily_top_k.sum())
    daily_alert_rates = daily_top_k / daily_rows
    days_without_positive = int(np.sum(positive_by_day == 0))
    return {
        "fraction": float(fraction),
        "recall": float(recovered / positives) if positives else None,
        "true_positives_retrieved": recovered,
        "positive_rows": positives,
        "selected_rows": selected,
        "days": int(len(daily_alert_rates)),
        "days_without_positives": days_without_positive,
        "mean_daily_selected_fraction": float(np.mean(daily_alert_rates)),
        "grid_id_tie_break": "ascending",
    }


def evaluate(labels: np.ndarray, probabilities: np.ndarray, threshold: float,
             issue_times: pd.Series | np.ndarray | None = None,
             grid_ids: pd.Series | np.ndarray | None = None) -> dict:
    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.clip(np.asarray(probabilities, dtype=float), 1e-8, 1 - 1e-8)
    pred = (probabilities >= threshold).astype(np.int8)
    matrix = confusion_matrix(labels, pred, labels=[0, 1])
    try:
        roc_auc: float | None = float(roc_auc_score(labels, probabilities))
    except ValueError:
        roc_auc = None
    bins = calibration_bins(labels, probabilities)
    ece = (sum(item["n"] * abs(item["observed_rate"] - item["predicted_mean"])
               for item in bins) / max(len(labels), 1))
    result = {
        "rows": int(len(labels)), "positive_rows": int(labels.sum()),
        "prevalence": float(labels.mean()),
        "brier": float(brier_score_loss(labels, probabilities)),
        "log_loss": float(log_loss(labels, probabilities, labels=[0, 1])),
        "average_precision": float(average_precision_score(labels, probabilities)),
        "roc_auc_secondary": roc_auc,
        "threshold_from_validation": float(threshold),
        "precision": float(precision_score(labels, pred, zero_division=0)),
        "recall": float(recall_score(labels, pred, zero_division=0)),
        "f1": float(f1_score(labels, pred, zero_division=0)),
        "confusion_matrix": {"tn": int(matrix[0, 0]), "fp": int(matrix[0, 1]),
                             "fn": int(matrix[1, 0]), "tp": int(matrix[1, 1])},
        "calibration_slope_intercept": calibration_slope_intercept(labels, probabilities),
        "reliability_bins": bins,
        "ece_10_quantile_bins": float(ece),
    }
    if issue_times is not None and grid_ids is not None:
        dates = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True)).strftime("%Y-%m-%d")
        alerted = probabilities >= threshold
        day_codes, day_names = pd.factorize(dates, sort=True)
        daily_total = np.bincount(day_codes, minlength=len(day_names)).astype(float)
        daily_alerts = np.bincount(day_codes, weights=alerted.astype(np.int8),
                                   minlength=len(day_names))
        result["daily_alert_budget"] = {
            "threshold": float(threshold),
            "rows_alerted": int(alerted.sum()),
            "overall_alert_fraction": float(alerted.mean()),
            "mean_daily_alert_fraction": float(np.mean(daily_alerts / daily_total)),
            "days_over_5pct": int(np.sum(daily_alerts / daily_total > ALERT_BUDGET_FRACTION)),
            "maximum_daily_alert_fraction": float(np.max(daily_alerts / daily_total)),
        }
        result["recall_at_5pct"] = top_fraction_recall(
            labels, probabilities, issue_times, grid_ids, 0.05)
        result["recall_at_20pct"] = top_fraction_recall(
            labels, probabilities, issue_times, grid_ids, 0.20)
    return result


def fit_monthly_baseline(train: pd.DataFrame,
                         alpha_rows: int = SEASONAL_BASELINE_ALPHA_ROWS) -> dict[str, Any]:
    if len(train) == 0 or alpha_rows < 0:
        raise ValueError("monthly_baseline_requires_training_rows_and_nonnegative_smoothing")
    global_rate = float(train.target.mean())
    month_probabilities: dict[str, float] = {}
    month_rows: dict[str, int] = {}
    month_positive_rows: dict[str, int] = {}
    months = train.issue_time_utc.dt.month.to_numpy()
    targets = train.target.to_numpy(dtype=np.int8)
    for month in range(1, 13):
        selected = months == month
        rows = int(selected.sum())
        positives = int(targets[selected].sum())
        month_key = f"{month:02d}"
        month_probabilities[month_key] = float(
            (positives + alpha_rows * global_rate) / (rows + alpha_rows)
            if rows + alpha_rows else global_rate
        )
        month_rows[month_key] = rows
        month_positive_rows[month_key] = positives
    return {
        "fit_on": "training split only",
        "global_prevalence": global_rate,
        "smoothing_alpha_rows": int(alpha_rows),
        "month_probabilities": month_probabilities,
        "month_rows": month_rows,
        "month_positive_rows": month_positive_rows,
        "formula": "(month positives + alpha * training prevalence) / (month rows + alpha)",
    }


def predict_monthly_baseline(frame: pd.DataFrame, state: dict[str, Any]) -> np.ndarray:
    months = frame.issue_time_utc.dt.month.astype(str).str.zfill(2)
    lookup = state.get("month_probabilities", {})
    fallback = float(state["global_prevalence"])
    return months.map(lookup).fillna(fallback).to_numpy(dtype=float)


def monthly_metrics(frame: pd.DataFrame, probabilities: np.ndarray,
                    threshold: float) -> dict[str, dict[str, Any]]:
    work = frame[["issue_time_utc", "grid_id", "target"]].copy()
    work["probability"] = probabilities
    work["month"] = work.issue_time_utc.dt.strftime("%Y-%m")
    results = {}
    for month, group in work.groupby("month", sort=True):
        results[month] = evaluate(
            group.target.to_numpy(dtype=np.int8), group.probability.to_numpy(dtype=float),
            threshold, group.issue_time_utc, group.grid_id,
        )
    return results


def _top_fraction_daily_counts(labels: np.ndarray, probabilities: np.ndarray,
                               issue_times: pd.Series | np.ndarray,
                               grid_ids: pd.Series | np.ndarray,
                               fraction: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=float)
    dates = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True)).strftime("%Y-%m-%d")
    grid_ids = np.asarray(grid_ids).astype(str)
    day_codes, day_names = pd.factorize(dates, sort=True)
    daily_rows = np.bincount(day_codes, minlength=len(day_names))
    daily_top_k = np.maximum(1, np.ceil(fraction * daily_rows).astype(int))
    order = np.lexsort((grid_ids, -probabilities, day_codes))
    starts = np.cumsum(daily_rows) - daily_rows
    rank_within_day = np.arange(len(order)) - np.repeat(starts, daily_rows)
    selected_rows = rank_within_day < np.repeat(daily_top_k, daily_rows)
    true_positives = np.bincount(day_codes[order][selected_rows],
                                 weights=labels[order][selected_rows],
                                 minlength=len(day_names)).astype(np.int64)
    positive_rows = np.bincount(day_codes, weights=labels,
                                minlength=len(day_names)).astype(np.int64)
    return day_names.astype(str), true_positives, positive_rows


def paired_weekly_block_bootstrap(labels: np.ndarray, model_probabilities: np.ndarray,
                                 baseline_probabilities: np.ndarray,
                                 issue_times: pd.Series | np.ndarray,
                                 grid_ids: pd.Series | np.ndarray,
                                 replicates: int = 100, seed: int = 42) -> dict[str, Any]:
    """Paired bootstrap by ISO-week blocks; differences are model minus baseline."""
    if replicates == 0:
        return {"status": "not_run", "reason": "bootstrap_replicates_is_zero"}
    labels = np.asarray(labels, dtype=np.int8)
    model_probabilities = np.asarray(model_probabilities, dtype=float)
    baseline_probabilities = np.asarray(baseline_probabilities, dtype=float)
    times = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True))
    grid_ids = np.asarray(grid_ids).astype(str)
    if not (len(labels) == len(model_probabilities) == len(baseline_probabilities)
            == len(times) == len(grid_ids)):
        raise ValueError("weekly_bootstrap_inputs_must_be_aligned")
    weeks = times.strftime("%G-%V").to_numpy()
    week_names = np.unique(weeks)
    if len(week_names) < 2:
        return {"status": "not_run", "reason": "fewer_than_two_week_blocks"}
    positions_by_week = {name: np.flatnonzero(weeks == name) for name in week_names}
    model_days, model_daily_tp, model_daily_positive = _top_fraction_daily_counts(
        labels, model_probabilities, times, grid_ids, 0.05)
    baseline_days, baseline_daily_tp, baseline_daily_positive = _top_fraction_daily_counts(
        labels, baseline_probabilities, times, grid_ids, 0.05)
    if not np.array_equal(model_days, baseline_days):
        raise ValueError("weekly_bootstrap_day_groups_mismatch")
    day_weeks = pd.DatetimeIndex(pd.to_datetime(model_days, utc=True)).strftime("%G-%V").to_numpy()
    week_codes = pd.Index(week_names).get_indexer(day_weeks)
    if (week_codes < 0).any():
        raise ValueError("weekly_bootstrap_missing_week_for_day")
    weekly_model_tp = np.bincount(week_codes, weights=model_daily_tp,
                                  minlength=len(week_names))
    weekly_baseline_tp = np.bincount(week_codes, weights=baseline_daily_tp,
                                     minlength=len(week_names))
    weekly_positive = np.bincount(week_codes, weights=model_daily_positive,
                                  minlength=len(week_names))
    row_week_codes = pd.Index(week_names).get_indexer(weeks)
    weekly_rows = np.bincount(row_week_codes, minlength=len(week_names))
    brier_difference_by_row = ((model_probabilities - labels) ** 2
                               - (baseline_probabilities - labels) ** 2)
    weekly_brier_difference_sum = np.bincount(
        row_week_codes, weights=brier_difference_by_row, minlength=len(week_names))
    rng = np.random.default_rng(seed)
    differences: dict[str, list[float]] = {
        "average_precision": [], "brier": [], "recall_at_5pct": []}
    for _ in range(replicates):
        sampled_week_indexes = rng.integers(0, len(week_names), size=len(week_names))
        label_parts, model_parts, baseline_parts = [], [], []
        for week_index in sampled_week_indexes:
            indexes = positions_by_week[week_names[week_index]]
            label_parts.append(labels[indexes])
            model_parts.append(model_probabilities[indexes])
            baseline_parts.append(baseline_probabilities[indexes])
        sample_labels = np.concatenate(label_parts)
        sample_model = np.concatenate(model_parts)
        sample_baseline = np.concatenate(baseline_parts)
        if np.unique(sample_labels).size < 2:
            continue
        differences["average_precision"].append(float(
            average_precision_score(sample_labels, sample_model)
            - average_precision_score(sample_labels, sample_baseline)))
        total_rows = int(weekly_rows[sampled_week_indexes].sum())
        differences["brier"].append(float(
            weekly_brier_difference_sum[sampled_week_indexes].sum() / total_rows))
        sample_positives = int(weekly_positive[sampled_week_indexes].sum())
        model_recall = (weekly_model_tp[sampled_week_indexes].sum() / sample_positives
                        if sample_positives else 0.0)
        baseline_recall = (weekly_baseline_tp[sampled_week_indexes].sum() / sample_positives
                           if sample_positives else 0.0)
        differences["recall_at_5pct"].append(float(model_recall - baseline_recall))
    intervals = {}
    for metric, values in differences.items():
        if not values:
            intervals[metric] = None
            continue
        intervals[metric] = {
            "ci_95_low": float(np.quantile(values, 0.025)),
            "ci_95_high": float(np.quantile(values, 0.975)),
            "mean_difference": float(np.mean(values)),
            "valid_replicates": len(values),
        }
    return {"status": "complete", "method": "paired ISO-week block bootstrap",
            "requested_replicates": int(replicates), "seed": int(seed),
            "week_blocks": int(len(week_names)), "difference_direction": "model minus baseline",
            "metrics": intervals}


def split_masks(data: pd.DataFrame) -> dict[str, np.ndarray]:
    issue_times = pd.to_datetime(data.issue_time_utc, utc=True)
    if not issue_times.eq(issue_times.dt.floor("D")).all():
        raise ValueError("issue_times_must_be_utc_daily_midnight_for_24h_split")
    year = issue_times.dt.year.to_numpy()
    month = issue_times.dt.month.to_numpy()
    return {
        "train": np.isin(year, [2022, 2023]),
        "calibration": (year == 2024) & (month <= 6),
        "validation": (year == 2024) & (month >= 7),
        "test": year == 2025,
    }


def select_spatial_holdout_blocks(data: pd.DataFrame, fraction: float = 0.2,
                                  seed: int = 42) -> list[str]:
    blocks = np.array(sorted(data.spatial_block.unique()), dtype=object)
    if len(blocks) < 5:
        raise ValueError("insufficient_spatial_blocks")
    count = max(1, int(round(len(blocks) * fraction)))
    rng = np.random.default_rng(seed)
    return sorted(map(str, rng.choice(blocks, size=count, replace=False)))


def train_candidate(kind: str, data: pd.DataFrame, masks: dict[str, np.ndarray],
                    seed: int, n_jobs: int,
                    feature_columns: list[str] | None = None
                    ) -> tuple[Any, SigmoidProbabilityCalibrator, dict]:
    feature_columns = feature_columns or FEATURE_COLUMNS
    x_train = data.loc[masks["train"], feature_columns].to_numpy(dtype=np.float32)
    y_train = data.loc[masks["train"], "target"].to_numpy(dtype=np.int8)
    x_cal = data.loc[masks["calibration"], feature_columns].to_numpy(dtype=np.float32)
    y_cal = data.loc[masks["calibration"], "target"].to_numpy(dtype=np.int8)
    x_val = data.loc[masks["validation"], feature_columns].to_numpy(dtype=np.float32)
    y_val = data.loc[masks["validation"], "target"].to_numpy(dtype=np.int8)
    if len(np.unique(y_cal)) != 2 or len(np.unique(y_val)) != 2:
        raise ValueError(f"split_class_coverage_failed_{kind}")
    estimator = make_estimator(kind, seed, y_train, n_jobs)
    estimator.fit(x_train, y_train)
    calibrator = SigmoidProbabilityCalibrator().fit(estimator.predict_proba(x_cal)[:, 1], y_cal)
    val_prob = calibrator.predict(estimator.predict_proba(x_val)[:, 1])
    val_frame = data.loc[masks["validation"]]
    threshold, threshold_selection = choose_alert_threshold(
        y_val, val_prob, val_frame.issue_time_utc)
    return estimator, calibrator, {
        "threshold": threshold,
        "threshold_selection": threshold_selection,
        "validation_metrics": evaluate(y_val, val_prob, threshold,
                                        val_frame.issue_time_utc, val_frame.grid_id),
        "train_rows": int(len(y_train)), "train_positives": int(y_train.sum()),
        "calibration_rows": int(len(y_cal)), "validation_rows": int(len(y_val)),
        "feature_columns": list(feature_columns),
    }


def train(gold_run_id: str, models: list[str] | None = None,
          output_run_id: str | None = None, seed: int = 42,
          n_jobs: int | None = None, include_spatial_holdout: bool = True,
          bootstrap_replicates: int = 100) -> Path:
    started = datetime.now(UTC)
    run_id = output_run_id or f"forest_model_{started.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    safe_model_run_id(run_id)
    output_dir = (MODEL_ROOT / run_id).resolve()
    if not output_dir.is_relative_to(MODEL_ROOT.resolve()):
        raise ValueError("model_output_path_outside_data_root")
    output_dir.mkdir(parents=True, exist_ok=False)
    models = models or ["lr", "rf", "xgb"]
    if not models or any(model not in {"lr", "rf", "xgb"} for model in models):
        raise ValueError("models_must_be_lr_rf_and_or_xgb")
    if len(set(models)) != len(models):
        raise ValueError("duplicate_model_candidate")
    if bootstrap_replicates < 0:
        raise ValueError("bootstrap_replicates_must_be_nonnegative")
    worker_count = n_jobs or max(1, min(8, os.cpu_count() or 1))
    data, input_hashes, gold = read_gold(gold_run_id)
    masks = split_masks(data)
    split_counts = {}
    for name, mask in masks.items():
        labels = data.loc[mask, "target"]
        if mask.sum() == 0 or labels.nunique() != 2:
            raise ValueError(f"temporal_split_invalid_{name}")
        split_counts[name] = {"rows": int(mask.sum()), "positive_rows": int(labels.sum()),
                              "positive_rate": float(labels.mean())}

    train_rows = data.loc[masks["train"]]
    train_prevalence = float(train_rows.target.mean())
    y_val = data.loc[masks["validation"], "target"].to_numpy(dtype=np.int8)
    val = data.loc[masks["validation"]]
    baseline_val = np.full(len(y_val), train_prevalence, dtype=float)
    baseline_threshold, baseline_threshold_selection = choose_alert_threshold(
        y_val, baseline_val, val.issue_time_utc)
    baseline_validation = evaluate(y_val, baseline_val, baseline_threshold,
                                   val.issue_time_utc, val.grid_id)
    monthly_baseline = fit_monthly_baseline(train_rows)
    monthly_val = predict_monthly_baseline(val, monthly_baseline)
    monthly_baseline_threshold, monthly_threshold_selection = choose_alert_threshold(
        y_val, monthly_val, val.issue_time_utc)
    monthly_baseline_validation = evaluate(
        y_val, monthly_val, monthly_baseline_threshold, val.issue_time_utc, val.grid_id)

    candidates: dict[str, dict] = {}
    estimators: dict[str, Any] = {}
    calibrators: dict[str, SigmoidProbabilityCalibrator] = {}
    for kind in models:
        print(f"[model] fitting {kind} on {int(masks['train'].sum()):,} chronological training rows", flush=True)
        estimator, calibrator, result = train_candidate(kind, data, masks, seed, worker_count)
        estimators[kind] = estimator
        calibrators[kind] = calibrator
        candidates[kind] = result
        print(f"[model] {kind} validation AP={result['validation_metrics']['average_precision']:.6f}; "
              f"Brier={result['validation_metrics']['brier']:.8f}", flush=True)
    selected = min(candidates, key=lambda kind: (
        -candidates[kind]["validation_metrics"]["average_precision"], kind))
    threshold = candidates[selected]["threshold"]
    selection_lock = {
        "protocol": "SRS-03 validation Average Precision; global threshold maximizes recall subject to mean daily alert rate <= 5%",
        "split_version": SPLIT_VERSION,
        "gold_run_id": gold_run_id,
        "candidate_models": list(models),
        "selected_model": selected,
        "selection_metric": "validation_average_precision",
        "validation_average_precision": candidates[selected]["validation_metrics"]["average_precision"],
        "threshold": threshold,
        "threshold_selection": candidates[selected]["threshold_selection"],
        "feature_columns": FEATURE_COLUMNS,
        "seed": seed,
        "locked_at_utc": datetime.now(UTC).isoformat(),
        "code_sha256": sha256_file(Path(__file__)),
        "statement": "Written before any held-out 2025 prediction or test metric is computed.",
    }
    selection_lock_path = output_dir / "selection_locked_before_test.json"
    save_json(selection_lock_path, selection_lock)
    selection_lock_sha256 = sha256_file(selection_lock_path)
    print(f"[model] selected {selected} by validation AP; threshold fits mean daily 5% alert budget; scoring held-out 2025",
          flush=True)
    selected_estimator = estimators[selected]
    selected_calibrator = calibrators[selected]

    test = data.loc[masks["test"]].copy()
    test_raw = selected_estimator.predict_proba(test[FEATURE_COLUMNS].to_numpy(dtype=np.float32))[:, 1]
    test_prob = selected_calibrator.predict(test_raw)
    test_metrics = evaluate(test.target.to_numpy(dtype=np.int8), test_prob, threshold,
                            test.issue_time_utc, test.grid_id)
    baseline_test_metrics = evaluate(
        test.target.to_numpy(dtype=np.int8), np.full(len(test), train_prevalence),
        baseline_threshold, test.issue_time_utc, test.grid_id)
    monthly_test = predict_monthly_baseline(test, monthly_baseline)
    monthly_baseline_test_metrics = evaluate(
        test.target.to_numpy(dtype=np.int8), monthly_test, monthly_baseline_threshold,
        test.issue_time_utc, test.grid_id)
    selected_by_month = monthly_metrics(test, test_prob, threshold)
    test_without_history = test.detection_count_7d.eq(0).to_numpy()
    test_with_history = ~test_without_history
    fire_history_groups = {
        "detection_count_7d_zero": evaluate(
            test.loc[test_without_history, "target"].to_numpy(dtype=np.int8),
            test_prob[test_without_history], threshold,
            test.loc[test_without_history, "issue_time_utc"],
            test.loc[test_without_history, "grid_id"],
        ) if test_without_history.any() else None,
        "detection_count_7d_positive": evaluate(
            test.loc[test_with_history, "target"].to_numpy(dtype=np.int8),
            test_prob[test_with_history], threshold,
            test.loc[test_with_history, "issue_time_utc"],
            test.loc[test_with_history, "grid_id"],
        ) if test_with_history.any() else None,
    }

    print(f"[model] fitting {selected} no-fire-history ablation", flush=True)
    ablation_estimator, ablation_calibrator, ablation_validation = train_candidate(
        selected, data, masks, seed, worker_count, NO_FIRE_HISTORY_COLUMNS)
    ablation_raw = ablation_estimator.predict_proba(
        test[NO_FIRE_HISTORY_COLUMNS].to_numpy(dtype=np.float32))[:, 1]
    ablation_prob = ablation_calibrator.predict(ablation_raw)
    ablation_test_metrics = evaluate(
        test.target.to_numpy(dtype=np.int8), ablation_prob,
        ablation_validation["threshold"], test.issue_time_utc, test.grid_id)

    bootstrap_global = paired_weekly_block_bootstrap(
        test.target.to_numpy(dtype=np.int8), test_prob,
        np.full(len(test), train_prevalence), test.issue_time_utc, test.grid_id,
        replicates=bootstrap_replicates, seed=seed)
    bootstrap_monthly = paired_weekly_block_bootstrap(
        test.target.to_numpy(dtype=np.int8), test_prob, monthly_test,
        test.issue_time_utc, test.grid_id, replicates=bootstrap_replicates, seed=seed)
    test_predictions = test[KEYS + ["target", "label_status"]].copy()
    test_predictions["probability"] = test_prob.astype(np.float32)
    test_predictions["probability_pct"] = (test_prob * 100).round(4).astype(np.float32)
    test_predictions["risk_band"] = np.where(test_prob >= threshold, "attention_threshold", "below_threshold")
    predictions_dir = output_dir / "predictions"
    predictions_dir.mkdir(parents=True, exist_ok=True)
    test_prediction_path = predictions_dir / "heldout_test.parquet"
    test_predictions.to_parquet(test_prediction_path, index=False)

    latest_issue = test.issue_time_utc.max()
    latest = test.loc[test.issue_time_utc.eq(latest_issue), ["grid_id"]].copy()
    latest["probability"] = test_prob[test.issue_time_utc.eq(latest_issue)]
    grid_path = DATA_ROOT / gold_run_id / "gold" / "grid_5000m.parquet"
    try:
        import geopandas as gpd
        grid = gpd.read_parquet(grid_path, columns=["grid_id", "geometry", "center_lon", "center_lat",
                                                   "forest_fraction", "elevation_center_m", "slope_estimate_deg"])
        mapped = grid.merge(latest, on="grid_id", how="inner", validate="one_to_one")
        if mapped.crs is None:
            raise ValueError("gold_grid_crs_missing")
        mapped = mapped.to_crs("EPSG:4326")
        mapped["issue_time_utc"] = latest_issue.isoformat()
        mapped["target_horizon_hours"] = 24
        mapped["model_run_id"] = run_id
        mapped["risk_band"] = np.where(mapped.probability >= threshold, "attention_threshold", "below_threshold")
        geojson_path = predictions_dir / "heldout_test_latest_day.geojson"
        geojson_path.write_text(mapped.to_json(drop_id=True), encoding="utf-8")
    except Exception as error:
        # GeoJSON is part of the project output contract; fail the run rather
        # than silently produce a model without the map artifact.
        raise RuntimeError(f"geojson_export_failed_{type(error).__name__}") from error

    spatial_result: dict[str, Any] | None = None
    if include_spatial_holdout:
        print("[model] fitting spatial-block holdout evaluation", flush=True)
        heldout_blocks = select_spatial_holdout_blocks(data, seed=seed)
        held = data.spatial_block.isin(heldout_blocks).to_numpy()
        spatial_masks = {
            "train": masks["train"] & ~held,
            "calibration": masks["calibration"] & ~held,
            "validation": masks["validation"] & ~held,
            "test": masks["test"] & held,
        }
        if (spatial_masks["train"].sum() == 0 or spatial_masks["calibration"].sum() == 0
                or spatial_masks["test"].sum() == 0):
            raise ValueError("spatial_holdout_split_empty")
        spatial_estimator, spatial_calibrator, spatial_train_result = train_candidate(
            selected, data, spatial_masks, seed, worker_count
        )
        # Threshold selection remains tied to the spatial validation block.
        spatial_test = data.loc[spatial_masks["test"]]
        spatial_raw = spatial_estimator.predict_proba(
            spatial_test[FEATURE_COLUMNS].to_numpy(dtype=np.float32)
        )[:, 1]
        spatial_prob = spatial_calibrator.predict(spatial_raw)
        spatial_prevalence = float(data.loc[spatial_masks["train"], "target"].mean())
        spatial_result = {
            "heldout_blocks": heldout_blocks,
            "heldout_block_count": len(heldout_blocks),
            "train_rows": int(spatial_masks["train"].sum()),
            "calibration_rows": int(spatial_masks["calibration"].sum()),
            "validation_rows": int(spatial_masks["validation"].sum()),
            "test_metrics": evaluate(spatial_test.target.to_numpy(dtype=np.int8),
                                      spatial_prob, spatial_train_result["threshold"],
                                      spatial_test.issue_time_utc, spatial_test.grid_id),
            "global_prevalence_baseline_test": evaluate(
                spatial_test.target.to_numpy(dtype=np.int8),
                np.full(len(spatial_test), spatial_prevalence, dtype=float),
                float(np.nextafter(spatial_prevalence, np.inf)),
                spatial_test.issue_time_utc, spatial_test.grid_id,
            ),
            "prevalence_fit_on_spatial_train": spatial_prevalence,
        }
        joblib.dump({"estimator": spatial_estimator, "calibrator": spatial_calibrator,
                     "feature_columns": FEATURE_COLUMNS, "spatial_holdout_blocks": heldout_blocks},
                    output_dir / "spatial_holdout_model.joblib")

    joblib.dump({"estimator": selected_estimator, "calibrator": selected_calibrator,
                 "feature_columns": FEATURE_COLUMNS, "model_kind": selected,
                 "gold_run_id": gold_run_id, "retrospective_only": True,
                 "threshold_from_validation": threshold}, output_dir / "model.joblib")
    reloaded = joblib.load(output_dir / "model.joblib")
    verify_count = min(256, len(test))
    verify_x = test[FEATURE_COLUMNS].iloc[:verify_count].to_numpy(dtype=np.float32)
    reloaded_prob = reloaded["calibrator"].predict(
        reloaded["estimator"].predict_proba(verify_x)[:, 1]
    )
    expected_prob = test_prob[:verify_count]
    max_abs_error = float(np.max(np.abs(reloaded_prob - expected_prob))) if verify_count else 0.0
    if verify_count == 0 or not np.allclose(reloaded_prob, expected_prob, rtol=1e-6, atol=1e-8):
        raise RuntimeError(f"model_artifact_reload_mismatch_max_abs_error_{max_abs_error}")
    artifact_reproducibility = {
        "verified": True,
        "rows_compared": verify_count,
        "max_absolute_probability_error": max_abs_error,
        "method": "reload joblib in-process and reproduce held-out probabilities from feature columns only",
        "label_used_for_prediction": False,
    }
    save_json(output_dir / "reproducibility_check.json", artifact_reproducibility)
    candidate_evaluations = {}
    for kind, item in candidates.items():
        candidate_test_prob = calibrators[kind].predict(
            estimators[kind].predict_proba(
                test[FEATURE_COLUMNS].to_numpy(dtype=np.float32))[:, 1])
        candidate_evaluations[kind] = {
            "validation": item["validation_metrics"],
            "test": evaluate(test.target.to_numpy(dtype=np.int8), candidate_test_prob,
                              item["threshold"], test.issue_time_utc, test.grid_id),
            "threshold_from_validation": item["threshold"],
            "threshold_selection": item["threshold_selection"],
            "feature_columns": item["feature_columns"],
        }
    evaluations = {
        "baseline_global_prevalence": {"prevalence_fit_on_train": train_prevalence,
                                       "validation_metrics": baseline_validation,
                                       "threshold_selection": baseline_threshold_selection,
                                       "test_metrics": baseline_test_metrics},
        "baseline_smoothed_monthly": {
            "model": monthly_baseline,
            "validation_metrics": monthly_baseline_validation,
            "test_metrics": monthly_baseline_test_metrics,
            "threshold_from_validation": monthly_baseline_threshold,
            "threshold_selection": monthly_threshold_selection,
        },
        "candidates": candidate_evaluations,
        "selection": {
            "selected_by_validation_average_precision": selected,
            "metric": "average_precision",
            "selected_validation_metrics": candidates[selected]["validation_metrics"],
            "threshold_from_validation": threshold,
            "threshold_selection": candidates[selected]["threshold_selection"],
            "selection_lock_sha256": selection_lock_sha256,
        },
        "selected_by_validation_average_precision": selected,
        "selected_model_test": test_metrics,
        "baseline_test": baseline_test_metrics,
        "baseline_smoothed_monthly_test": monthly_baseline_test_metrics,
        "monthly_test_metrics": selected_by_month,
        "fire_history_subgroups_test": fire_history_groups,
        "ablations": {
            "no_fire_history": {
                "model_kind": selected,
                "excluded_features": [column for column in FEATURE_COLUMNS
                                      if column not in NO_FIRE_HISTORY_COLUMNS],
                "remaining_features": NO_FIRE_HISTORY_COLUMNS,
                "validation_metrics": ablation_validation["validation_metrics"],
                "test_metrics": ablation_test_metrics,
            },
        },
        "paired_weekly_block_bootstrap": {
            "against_global_prevalence": bootstrap_global,
            "against_smoothed_monthly": bootstrap_monthly,
        },
        "spatial_holdout": spatial_result,
        "threshold_policy": "global validation score threshold maximizing recall under a mean daily alert fraction <= 5%; retrospective decision aid only",
    }
    evaluation_path = output_dir / "evaluation.json"
    save_json(evaluation_path, evaluations)

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        bins = test_metrics["reliability_bins"]
        figure, axis = plt.subplots(figsize=(7, 6))
        axis.plot([0, 1], [0, 1], linestyle="--", color="#64748b", label="Perfect calibration")
        if bins:
            axis.plot([item["predicted_mean"] for item in bins],
                      [item["observed_rate"] for item in bins], marker="o",
                      color="#c2410c", label="Held-out 2025")
        axis.set(xlabel="Mean predicted probability", ylabel="Observed detection rate",
                 title="Reliability diagram — retrospective held-out test")
        axis.legend()
        axis.grid(alpha=0.2)
        figure.tight_layout()
        figure.savefig(output_dir / "reliability_test.png", dpi=150)
        plt.close(figure)
    except Exception as error:
        raise RuntimeError(f"reliability_plot_failed_{type(error).__name__}") from error

    package_versions = {}
    for package in ("numpy", "pandas", "scikit-learn", "xgboost", "pyarrow", "geopandas", "joblib"):
        try:
            from importlib.metadata import version
            package_versions[package] = version(package)
        except Exception:
            package_versions[package] = "unavailable"
    try:
        git_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, check=True,
            capture_output=True, text=True, timeout=5,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        git_commit = None
    model_parameters = {
        "lr": {"class_weight": "balanced", "max_iter": 300, "solver": "lbfgs",
               "C": 1.0, "preprocessing": ["median imputation", "standard scaling"]},
        "rf": {"n_estimators": 120, "max_depth": 12, "min_samples_leaf": 25,
               "max_samples": 0.65, "max_features": 0.8,
               "class_weight": "balanced_subsample"},
        "xgb": {"n_estimators": 220, "max_depth": 5, "learning_rate": 0.05,
                "subsample": 0.8, "colsample_bytree": 0.8, "min_child_weight": 20,
                "reg_lambda": 2.0, "class_weighting": "scale_pos_weight"},
    }
    model_path = output_dir / "model.joblib"
    report = {
        "run_id": run_id,
        "status": "complete",
        "created_at_utc": datetime.now(UTC).isoformat(),
        "duration_seconds": (datetime.now(UTC) - started).total_seconds(),
        "study": "Tay Nguyen, Vietnam; 5 km forest-eligible grid cells; UTC daily origin",
        "target": "probability of at least one NOAA-20 VIIRS standard FIRMS hotspot on ESA WorldCover tree-cover pixels in the following 24 hours",
        "target_limitations": ["A FIRMS detection is a hotspot proxy, not confirmed fire or ignition.",
                               "No-detection labels are weak proxies because satellite observability is unknown."],
        "retrospective_only": True,
        "deployment_ready": False,
        "operational_asof_gate": gold["quality"].get("progress_assessment", {}).get(
            "operational_asof_gate", "unverified"),
        "operational_blockers": ["ERA5 is retrospective; source publication vintages are not archived.",
                                 "FIRMS label maturity is estimated, not provider-verified.",
                                 "No operational weather forecast vintages are available in this Gold run."],
        "gold_run_id": gold_run_id,
        "snapshot_id": gold["manifest"].get("snapshot_id"),
        "feature_version": gold["manifest"].get("feature_version"),
        "label_version": gold["manifest"].get("label_version"),
        "split_version": SPLIT_VERSION,
        "git_commit": git_commit,
        "target_interval": {"start_inclusive": "issue_time_utc",
                            "end_exclusive": "issue_time_utc + 24 hours",
                            "split_boundaries_are_utc_daily_midnights": True},
        "grid_version": gold["manifest"].get("grid", {}).get("grid_version"),
        "period": gold["manifest"].get("period"),
        "forest_eligible_cells": gold["manifest"].get("grid", {}).get("forest_eligible_cells"),
        "row_count": int(len(data)),
        "positive_rows": int(data.target.sum()),
        "positive_prevalence": float(data.target.mean()),
        "feature_columns": FEATURE_COLUMNS,
        "split_counts": split_counts,
        "algorithm": {"candidates": models,
                      "selected_by_validation_average_precision": selected,
                      "selection_metric": "average_precision on 2024-07..2024-12 validation",
                      "parameters": {"seed": seed, "n_jobs": worker_count,
                                     "estimators": {kind: model_parameters[kind] for kind in models},
                                     "class_imbalance_policy": "class weighting; no negative sampling",
                                     "probability_calibration": "sigmoid fit on 2024-01..2024-06 calibration split"}},
        "threshold": {"value": threshold,
                      "selection": "maximum validation recall under mean daily alert fraction <= 5%",
                      "validation_policy_result": candidates[selected]["threshold_selection"],
                      "semantics": "retrospective prioritization tier; not an operational warning threshold"},
        "selection_lock": {"file": str(selection_lock_path.relative_to(ROOT)),
                           "sha256": selection_lock_sha256,
                           "written_before_test_predictions": True},
        "seasonal_baseline": monthly_baseline,
        "bootstrap_replicates": bootstrap_replicates,
        "evaluation_file": str(evaluation_path.relative_to(ROOT)),
        "predictions": {"heldout_test_parquet": str(test_prediction_path.relative_to(ROOT)),
                        "heldout_latest_day_geojson": str((predictions_dir / "heldout_test_latest_day.geojson").relative_to(ROOT)),
                        "latest_test_issue_time_utc": latest_issue.isoformat()},
        "model_artifact": str(model_path.relative_to(ROOT)),
        "model_sha256": sha256_file(model_path),
        "artifact_reproducibility": artifact_reproducibility,
        "input_sha256": input_hashes,
        "source_quality_summary": {"unknown_label_rows": gold["quality"].get("unknown_label_rows"),
                                   "target_api_coverage_fraction": gold["quality"].get("target_source_api_coverage_fraction"),
                                   "label_settlement_maturity_verified": gold["quality"].get("label_settlement_maturity_verified"),
                                   "operational_asof_eligible_rows": gold["quality"].get("operational_asof_eligible_rows")},
        "evaluation": evaluations,
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "package_versions": package_versions,
        "code_sha256": sha256_file(Path(__file__)),
        "artifacts": {},
    }
    for path in sorted(output_dir.rglob("*")):
        if path.is_file() and path.name != "report.json":
            report["artifacts"][str(path.relative_to(output_dir))] = {
                "bytes": path.stat().st_size, "sha256": sha256_file(path)
            }
    save_json(output_dir / "report.json", report)
    print(f"[model] artifacts complete at {output_dir}", flush=True)
    return output_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True,
                        help="Completed data/wildfire_risk/<run_id> Gold dataset")
    parser.add_argument("--run-id", help="Unique model output id; never overwrites a run")
    parser.add_argument("--models", default="lr,rf,xgb",
                        help="Comma-separated candidates: lr,rf,xgb (default: all three)")
    parser.add_argument("--n-jobs", type=int, help="Worker count (default: up to 8 CPUs)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bootstrap-replicates", type=int, default=100,
                        help="Paired ISO-week bootstrap repetitions for test-vs-baseline intervals")
    parser.add_argument("--skip-spatial-holdout", action="store_true",
                        help="Skip the additional 20%% spatial-block generalization fit")
    args = parser.parse_args()
    try:
        models = [part.strip().lower() for part in args.models.split(",") if part.strip()]
        output = train(args.gold_run_id, models, args.run_id, args.seed,
                       args.n_jobs, include_spatial_holdout=not args.skip_spatial_holdout,
                       bootstrap_replicates=args.bootstrap_replicates)
        report = json.loads((output / "report.json").read_text(encoding="utf-8"))
        print(json.dumps({"status": report["status"], "run_id": output.name,
                          "gold_run_id": args.gold_run_id,
                          "selected_model": report["algorithm"]["selected_by_validation_average_precision"],
                          "output": str(output), "retrospective_only": True},
                         ensure_ascii=False), flush=True)
        return 0
    except Exception as error:
        print(f"FAIL wildfire-risk model: {type(error).__name__}: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
