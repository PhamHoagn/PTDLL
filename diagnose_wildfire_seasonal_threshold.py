"""Retrospective full-season validation diagnostic for wildfire alert policies.

This diagnostic uses real rows from an existing Gold run. It fits only 2022,
calibrates on 2023, and selects/evaluates policies on the full 2024 calendar year.
It does not score 2025, publish forecasts, or claim as-of label availability.
Reports are written beneath data/wildfire_risk_models/diagnostics/ on drive D.
"""
from __future__ import annotations

import argparse
import json
import platform
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

import wildfire_risk_model as wildfire


UTC = timezone.utc
ROOT = Path(__file__).resolve().parent
DIAGNOSTIC_ROOT = wildfire.MODEL_ROOT / "diagnostics"
DIAGNOSTIC_SPLIT_VERSION = "retrospective_train_2022_cal_2023_validate_full_2024_v1"


def diagnostic_split_masks(data: pd.DataFrame) -> dict[str, np.ndarray]:
    """Return chronological masks without a 2025 test/evaluation partition."""
    issue_times = pd.to_datetime(data.issue_time_utc, utc=True)
    if not issue_times.eq(issue_times.dt.floor("D")).all():
        raise ValueError("issue_times_must_be_utc_daily_midnight_for_24h_split")
    years = issue_times.dt.year.to_numpy()
    masks = {
        "train": years == 2022,
        "calibration": years == 2023,
        "validation": years == 2024,
    }
    for name, mask in masks.items():
        if not mask.any() or data.loc[mask, "target"].nunique() != 2:
            raise ValueError(f"temporal_diagnostic_split_invalid_{name}")
    return masks


def split_summary(data: pd.DataFrame, masks: dict[str, np.ndarray]) -> dict[str, dict[str, Any]]:
    summary = {}
    for name, mask in masks.items():
        labels = data.loc[mask, "target"]
        times = data.loc[mask, "issue_time_utc"]
        summary[name] = {
            "rows": int(mask.sum()),
            "positive_rows": int(labels.sum()),
            "prevalence": float(labels.mean()),
            "first_issue_time_utc": times.min().isoformat(),
            "last_issue_time_utc": times.max().isoformat(),
        }
    return summary


def validate_run_config(run_id: str, models: list[str], n_jobs: int,
                        bootstrap_replicates: int) -> None:
    wildfire.safe_model_run_id(run_id)
    if not models or any(name not in {"lr", "rf", "xgb"} for name in models):
        raise ValueError("models_must_be_lr_rf_and_or_xgb")
    if len(set(models)) != len(models):
        raise ValueError("duplicate_model_candidate")
    if n_jobs < 1 or bootstrap_replicates < 0:
        raise ValueError("invalid_worker_or_bootstrap_count")


def load_diagnostic_inputs(gold_run_id: str):
    data, input_hashes, gold = wildfire.read_gold(gold_run_id)
    masks = diagnostic_split_masks(data)
    counts = split_summary(data, masks)
    expected_grid_cells = int(
        gold["manifest"].get("grid", {}).get("forest_eligible_cells", 0)
    )
    calendar_coverage = validate_full_year_grid_coverage(
        data, masks, expected_grid_cells
    )
    return data, input_hashes, gold, masks, counts, calendar_coverage


def create_plan(gold_run_id: str, run_id: str, models: list[str], n_jobs: int,
                bootstrap_replicates: int) -> dict[str, Any]:
    validate_run_config(run_id, models, n_jobs, bootstrap_replicates)
    _data, _input_hashes, gold, _masks, counts, coverage = load_diagnostic_inputs(gold_run_id)
    quality = gold["quality"]
    return {
        "status": "dry_run",
        "run_id": run_id,
        "gold_run_id": gold_run_id,
        "split_version": DIAGNOSTIC_SPLIT_VERSION,
        "split_counts": counts,
        "full_year_grid_coverage": coverage,
        "candidate_models": models,
        "n_jobs": n_jobs,
        "bootstrap_replicates": bootstrap_replicates,
        "2025_metrics_or_selection": False,
        "retrospective_only": True,
        "operational_asof_gate": quality.get("progress_assessment", {}).get(
            "operational_asof_gate", "unverified"
        ),
        "writes_or_network_requests_performed": False,
    }


def validate_full_year_grid_coverage(
    data: pd.DataFrame,
    masks: dict[str, np.ndarray],
    expected_grid_cells: int,
) -> dict[str, dict[str, Any]]:
    if expected_grid_cells < 1:
        raise ValueError("temporal_diagnostic_expected_grid_cells_invalid")
    canonical_grid_ids = frozenset(data.grid_id.astype(str).unique())
    if len(canonical_grid_ids) != expected_grid_cells:
        raise ValueError("temporal_diagnostic_grid_population_count_mismatch")
    expected_years = {"train": 2022, "calibration": 2023, "validation": 2024}
    coverage = {}
    for name, year in expected_years.items():
        subset = data.loc[masks[name], ["issue_time_utc", "grid_id"]]
        expected_dates = pd.date_range(
            start=f"{year}-01-01T00:00:00Z",
            end=f"{year + 1}-01-01T00:00:00Z",
            freq="D", inclusive="left",
        )
        actual_dates = pd.DatetimeIndex(
            subset.issue_time_utc.drop_duplicates().sort_values()
        )
        if not actual_dates.equals(expected_dates):
            raise ValueError(f"temporal_diagnostic_calendar_coverage_incomplete_{name}")
        rows_per_day = subset.groupby("issue_time_utc", sort=True).size().reindex(expected_dates)
        cells_per_day = subset.groupby("issue_time_utc", sort=True).grid_id.nunique().reindex(expected_dates)
        if (rows_per_day.isna().any() or cells_per_day.isna().any()
                or not rows_per_day.eq(expected_grid_cells).all()
                or not cells_per_day.eq(expected_grid_cells).all()):
            raise ValueError(f"temporal_diagnostic_grid_day_coverage_incomplete_{name}")
        for _issue_time, daily_rows in subset.groupby("issue_time_utc", sort=True):
            if frozenset(daily_rows.grid_id.astype(str)) != canonical_grid_ids:
                raise ValueError(f"temporal_diagnostic_grid_id_set_inconsistent_{name}")
        coverage[name] = {
            "year": year,
            "complete_utc_days": int(len(expected_dates)),
            "expected_grid_cells_per_day": expected_grid_cells,
            "canonical_grid_id_count": len(canonical_grid_ids),
            "minimum_rows_per_day": int(rows_per_day.min()),
            "maximum_rows_per_day": int(rows_per_day.max()),
            "minimum_unique_cells_per_day": int(cells_per_day.min()),
            "maximum_unique_cells_per_day": int(cells_per_day.max()),
        }
    return coverage


def capacity_selection_mask(
    probabilities: np.ndarray,
    issue_times: pd.Series | np.ndarray,
    grid_ids: pd.Series | np.ndarray,
    fraction: float,
) -> np.ndarray:
    probabilities = np.asarray(probabilities, dtype=float)
    dates = pd.DatetimeIndex(pd.to_datetime(issue_times, utc=True)).strftime("%Y-%m-%d")
    grid_ids = np.asarray(grid_ids).astype(str)
    if not (len(probabilities) == len(dates) == len(grid_ids)) or not len(probabilities):
        raise ValueError("capacity_policy_inputs_must_be_nonempty_and_aligned")
    if not np.isfinite(probabilities).all() or not 0 < fraction <= 1:
        raise ValueError("capacity_policy_probability_or_fraction_invalid")
    day_codes, day_names = pd.factorize(dates, sort=True)
    daily_rows = np.bincount(day_codes, minlength=len(day_names))
    daily_top_k = np.maximum(1, np.ceil(fraction * daily_rows).astype(int))
    order = np.lexsort((grid_ids, -probabilities, day_codes))
    starts = np.cumsum(daily_rows) - daily_rows
    rank_within_day = np.arange(len(order)) - np.repeat(starts, daily_rows)
    selected = np.zeros(len(probabilities), dtype=bool)
    selected[order[rank_within_day < np.repeat(daily_top_k, daily_rows)]] = True
    return selected


def detailed_capacity_metrics(
    labels: np.ndarray,
    probabilities: np.ndarray,
    issue_times: pd.Series | np.ndarray,
    grid_ids: pd.Series | np.ndarray,
    fraction: float,
) -> dict[str, Any]:
    metrics = wildfire.top_fraction_recall(
        labels, probabilities, issue_times, grid_ids, fraction
    )
    selected = int(metrics["selected_rows"])
    true_positives = int(metrics["true_positives_retrieved"])
    metrics["false_positive_rows"] = selected - true_positives
    metrics["precision"] = true_positives / selected if selected else 0.0
    return metrics


def capacity_policy_weekly_bootstrap(
    labels: np.ndarray,
    probabilities: np.ndarray,
    fixed_threshold: float,
    issue_times: pd.Series | np.ndarray,
    grid_ids: pd.Series | np.ndarray,
    fraction: float = 0.05,
    replicates: int = 100,
    seed: int = 42,
) -> dict[str, Any]:
    labels = np.asarray(labels, dtype=np.int8)
    probabilities = np.asarray(probabilities, dtype=float)
    times = pd.Series(pd.to_datetime(issue_times, utc=True))
    grid_ids = np.asarray(grid_ids).astype(str)
    if not (len(labels) == len(probabilities) == len(times) == len(grid_ids)):
        raise ValueError("capacity_bootstrap_inputs_must_be_aligned")
    if replicates < 0:
        raise ValueError("capacity_bootstrap_replicates_invalid")
    if replicates == 0:
        return {"status": "not_run", "reason": "bootstrap_replicates_is_zero"}

    fixed = probabilities >= fixed_threshold
    capacity = capacity_selection_mask(probabilities, times, grid_ids, fraction)
    iso = times.dt.isocalendar()
    week_keys = iso.year.astype(str) + "-" + iso.week.astype(str).str.zfill(2)
    week_codes, week_names = pd.factorize(week_keys, sort=True)
    weekly_positive = np.bincount(week_codes, weights=labels, minlength=len(week_names))
    weekly_fixed_tp = np.bincount(week_codes, weights=labels * fixed, minlength=len(week_names))
    weekly_capacity_tp = np.bincount(week_codes, weights=labels * capacity, minlength=len(week_names))
    weekly_fixed_selected = np.bincount(week_codes, weights=fixed, minlength=len(week_names))
    weekly_capacity_selected = np.bincount(week_codes, weights=capacity, minlength=len(week_names))

    rng = np.random.default_rng(seed)
    recall_differences = []
    precision_differences = []
    for _ in range(replicates):
        draws = rng.integers(0, len(week_names), size=len(week_names))
        multiplicity = np.bincount(draws, minlength=len(week_names))
        positives = float(multiplicity @ weekly_positive)
        if positives <= 0:
            continue
        fixed_tp = float(multiplicity @ weekly_fixed_tp)
        capacity_tp = float(multiplicity @ weekly_capacity_tp)
        fixed_selected = float(multiplicity @ weekly_fixed_selected)
        capacity_selected = float(multiplicity @ weekly_capacity_selected)
        recall_differences.append((capacity_tp - fixed_tp) / positives)
        fixed_precision = fixed_tp / fixed_selected if fixed_selected else 0.0
        capacity_precision = capacity_tp / capacity_selected if capacity_selected else 0.0
        precision_differences.append(capacity_precision - fixed_precision)

    def interval(values: list[float]) -> dict[str, Any] | None:
        if not values:
            return None
        return {
            "mean_difference": float(np.mean(values)),
            "ci_95_low": float(np.quantile(values, 0.025)),
            "ci_95_high": float(np.quantile(values, 0.975)),
            "valid_replicates": len(values),
        }

    return {
        "status": "complete" if recall_differences else "no_valid_replicates",
        "method": "paired ISO-week block bootstrap",
        "difference_direction": "daily capacity policy minus fixed probability threshold",
        "fraction": float(fraction),
        "requested_replicates": int(replicates),
        "seed": int(seed),
        "week_blocks": int(len(week_names)),
        "metrics": {
            "recall": interval(recall_differences),
            "precision": interval(precision_differences),
        },
        "uncertainty_scope": (
            "conditional on the selected model and validation-fitted threshold; "
            "does not include model/policy selection uncertainty"
        ),
    }


def run_diagnostic(
    gold_run_id: str,
    run_id: str,
    models: list[str],
    seed: int,
    n_jobs: int,
    bootstrap_replicates: int,
) -> Path:
    validate_run_config(run_id, models, n_jobs, bootstrap_replicates)

    started = datetime.now(UTC)
    data, input_hashes, gold, masks, counts, calendar_coverage = load_diagnostic_inputs(gold_run_id)
    train_rows = data.loc[masks["train"]]
    validation = data.loc[masks["validation"]]
    y_validation = validation.target.to_numpy(dtype=np.int8)
    validation_times = validation.issue_time_utc
    validation_grid_ids = validation.grid_id

    train_prevalence = float(train_rows.target.mean())
    global_baseline_probabilities = np.full(len(validation), train_prevalence, dtype=float)
    global_threshold, global_threshold_selection = wildfire.choose_alert_threshold(
        y_validation, global_baseline_probabilities, validation_times
    )
    global_baseline_metrics = wildfire.evaluate(
        y_validation, global_baseline_probabilities, global_threshold,
        validation_times, validation_grid_ids,
    )

    monthly_state = wildfire.fit_monthly_baseline(train_rows)
    monthly_baseline_probabilities = wildfire.predict_monthly_baseline(validation, monthly_state)
    monthly_threshold, monthly_threshold_selection = wildfire.choose_alert_threshold(
        y_validation, monthly_baseline_probabilities, validation_times
    )
    monthly_baseline_metrics = wildfire.evaluate(
        y_validation, monthly_baseline_probabilities, monthly_threshold,
        validation_times, validation_grid_ids,
    )

    candidate_results: dict[str, dict[str, Any]] = {}
    candidate_probabilities: dict[str, np.ndarray] = {}
    for kind in models:
        estimator, calibrator, result = wildfire.train_candidate(
            kind, data, masks, seed, n_jobs
        )
        raw = estimator.predict_proba(
            validation[wildfire.FEATURE_COLUMNS].to_numpy(dtype=np.float32)
        )[:, 1]
        probabilities = calibrator.predict(raw)
        candidate_probabilities[kind] = probabilities
        candidate_results[kind] = {
            "threshold": result["threshold"],
            "threshold_selection": result["threshold_selection"],
            "validation_metrics": result["validation_metrics"],
            "monthly_metrics": wildfire.monthly_metrics(
                validation, probabilities, result["threshold"]
            ),
            "top_5pct_daily_capacity": detailed_capacity_metrics(
                y_validation, probabilities, validation_times, validation_grid_ids, 0.05
            ),
            "top_20pct_daily_capacity": detailed_capacity_metrics(
                y_validation, probabilities, validation_times, validation_grid_ids, 0.20
            ),
            "train_rows": result["train_rows"],
            "train_positives": result["train_positives"],
            "calibration_rows": result["calibration_rows"],
            "validation_rows": result["validation_rows"],
        }
        del estimator, calibrator, raw, probabilities

    selected = min(candidate_results, key=lambda name: (
        -candidate_results[name]["validation_metrics"]["average_precision"], name
    ))
    selected_probabilities = candidate_probabilities[selected]
    policy_bootstrap = capacity_policy_weekly_bootstrap(
        y_validation, selected_probabilities,
        candidate_results[selected]["threshold"], validation_times,
        validation_grid_ids, fraction=0.05,
        replicates=bootstrap_replicates, seed=seed,
    )
    bootstrap = {
        "selected_vs_global_prevalence": wildfire.paired_weekly_block_bootstrap(
            y_validation, selected_probabilities, global_baseline_probabilities,
            validation_times, validation_grid_ids, bootstrap_replicates, seed,
        ),
        "selected_vs_smoothed_monthly": wildfire.paired_weekly_block_bootstrap(
            y_validation, selected_probabilities, monthly_baseline_probabilities,
            validation_times, validation_grid_ids, bootstrap_replicates, seed,
        ),
    }

    quality = gold["quality"]
    manifest = gold["manifest"]
    report = {
        "run_id": run_id,
        "status": "complete",
        "created_at_utc": started.isoformat(),
        "duration_seconds": (datetime.now(UTC) - started).total_seconds(),
        "purpose": "retrospective sensitivity analysis of full-season threshold transfer",
        "retrospective_only": True,
        "operational_asof_gate": quality.get("progress_assessment", {}).get(
            "operational_asof_gate", "unverified"
        ),
        "label_settlement_maturity_verified": quality.get("label_settlement_maturity_verified"),
        "operational_asof_eligible_rows": quality.get("operational_asof_eligible_rows"),
        "asof_limitation": (
            "chronological split only; Gold has no provider-verified label settlement "
            "or row-level source availability, so this does not establish operational as-of safety"
        ),
        "gold_run_id": gold_run_id,
        "snapshot_id": manifest.get("snapshot_id"),
        "split_version": DIAGNOSTIC_SPLIT_VERSION,
        "split_counts": counts,
        "full_year_grid_coverage": calendar_coverage,
        "excluded_from_fit_calibration_validation": [2025],
        "note_on_2025": (
            "The shared Gold reader loads and hashes all partitions, including 2025, for integrity; "
            "this diagnostic excludes 2025 from fit, calibration, model/policy selection, and metrics. "
            "2025 was already inspected in a prior model run and is not an independent final test"
        ),
        "selection": {
            "metric": "average_precision_on_full_calendar_2024_validation",
            "selected_candidate": selected,
            "candidate_metrics": candidate_results,
            "validation_metrics_are_selection_data": True,
            "bootstrap_intervals_are_conditional": True,
            "interpretation": (
                "2024 metrics and intervals are selection-data diagnostics, not independent "
                "performance estimates; intervals do not account for candidate/threshold selection"
            ),
        },
        "baselines": {
            "global_prevalence": {
                "threshold": global_threshold,
                "threshold_selection": global_threshold_selection,
                "validation_metrics": global_baseline_metrics,
            },
            "smoothed_monthly": {
                "state": monthly_state,
                "threshold": monthly_threshold,
                "threshold_selection": monthly_threshold_selection,
                "validation_metrics": monthly_baseline_metrics,
            },
        },
        "paired_weekly_block_bootstrap": bootstrap,
        "fixed_threshold_vs_daily_top_5pct_bootstrap": policy_bootstrap,
        "policy_interpretation": {
            "fixed_threshold": "one probability cutoff selected on all 2024 validation days; mean daily budget can hide individual high-alert days",
            "top_fraction": "daily capacity-ranked list, not a probability threshold or calibrated probability",
            "policy_choice": "not approved for operational use; requires capacity/cost decision",
        },
        "input_sha256": input_hashes,
        "code_sha256": wildfire.sha256_file(Path(__file__)),
        "wildfire_model_code_sha256": wildfire.sha256_file(Path(wildfire.__file__)),
        "python_version": sys.version.split()[0],
        "platform": platform.platform(),
        "seed": seed,
        "n_jobs": n_jobs,
        "candidate_models": models,
        "bootstrap_replicates": bootstrap_replicates,
        "artifact_policy": "metrics only; no model or predictions saved; no 2025 test metrics",
    }
    output_root = DIAGNOSTIC_ROOT.resolve()
    output_dir = (output_root / run_id).resolve()
    if not output_dir.is_relative_to(output_root):
        raise ValueError("diagnostic_output_path_outside_data_root")
    output_dir.mkdir(parents=True, exist_ok=False)
    wildfire.save_json(output_dir / "report.json", report)
    return output_dir


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True,
                        help="Completed local Gold run; no source fetching is performed")
    parser.add_argument("--run-id", help="Unique diagnostic run ID; never overwrites")
    parser.add_argument("--models", default="lr,rf,xgb",
                        help="Comma-separated candidates: lr,rf,xgb")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--n-jobs", type=int, default=4)
    parser.add_argument("--bootstrap-replicates", type=int, default=100)
    parser.add_argument("--execute", action="store_true",
                        help="Fit candidates and write a retrospective diagnostic report; default is no-write dry-run")
    args = parser.parse_args()
    run_id = args.run_id or f"seasonal_diag_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    try:
        models = [part.strip().lower() for part in args.models.split(",") if part.strip()]
        if not args.execute:
            result = create_plan(args.gold_run_id, run_id, models,
                                 args.n_jobs, args.bootstrap_replicates)
        else:
            output = run_diagnostic(args.gold_run_id, run_id, models, args.seed,
                                    args.n_jobs, args.bootstrap_replicates)
            report = json.loads((output / "report.json").read_text(encoding="utf-8"))
            result = {
                "status": report["status"],
                "run_id": run_id,
                "selected_candidate": report["selection"]["selected_candidate"],
                "output": str(output),
                "retrospective_only": True,
                "operational_asof_gate": report["operational_asof_gate"],
            }
        print(json.dumps(result, ensure_ascii=False), flush=True)
        return 0
    except Exception as error:
        print(f"FAIL seasonal threshold diagnostic: {type(error).__name__}: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
