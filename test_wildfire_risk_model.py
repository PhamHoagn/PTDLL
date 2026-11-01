from __future__ import annotations

import numpy as np
import pandas as pd

from wildfire_risk_model import (SigmoidProbabilityCalibrator, evaluate,
                                 choose_alert_threshold, fit_monthly_baseline,
                                 make_estimator, paired_weekly_block_bootstrap,
                                 predict_monthly_baseline, select_spatial_holdout_blocks,
                                 split_masks, top_fraction_recall)


def test_temporal_splits_are_date_based_and_non_overlapping():
    frame = pd.DataFrame({"issue_time_utc": pd.to_datetime([
        "2022-12-31T00:00:00Z", "2023-01-01T00:00:00Z", "2024-06-30T00:00:00Z",
        "2024-07-01T00:00:00Z", "2025-01-01T00:00:00Z"], utc=True)})
    masks = split_masks(frame)
    assert [name for name, mask in masks.items() if mask[0]] == ["train"]
    assert [name for name, mask in masks.items() if mask[2]] == ["calibration"]
    assert [name for name, mask in masks.items() if mask[3]] == ["validation"]
    assert [name for name, mask in masks.items() if mask[4]] == ["test"]


def test_temporal_split_rejects_non_midnight_utc_origins():
    frame = pd.DataFrame({"issue_time_utc": pd.to_datetime([
        "2024-01-01T01:00:00Z"], utc=True)})
    try:
        split_masks(frame)
    except ValueError as error:
        assert "utc_daily_midnight" in str(error)
    else:
        raise AssertionError("non-midnight issue time should be rejected")


def test_probability_metrics_and_calibration_are_finite():
    labels = np.array([0, 0, 0, 1, 1, 1], dtype=np.int8)
    raw = np.array([0.01, 0.08, 0.15, 0.35, 0.7, 0.9])
    calibrator = SigmoidProbabilityCalibrator().fit(raw, labels)
    calibrated = calibrator.predict(raw)
    metrics = evaluate(labels, calibrated, 0.5)
    assert np.isfinite(calibrated).all()
    assert 0 <= metrics["brier"] <= 1
    assert 0 <= metrics["average_precision"] <= 1
    assert metrics["rows"] == 6
    assert metrics["confusion_matrix"]["tp"] + metrics["confusion_matrix"]["fn"] == 3


def test_spatial_holdout_selection_is_reproducible():
    frame = pd.DataFrame({"spatial_block": [f"{x}:{y}" for x in range(5) for y in range(5)]})
    first = select_spatial_holdout_blocks(frame, seed=17)
    second = select_spatial_holdout_blocks(frame, seed=17)
    assert first == second
    assert len(first) == 5


def test_monthly_baseline_is_smoothed_and_fitted_only_on_training_rows():
    train = pd.DataFrame({
        "issue_time_utc": pd.to_datetime(["2022-01-01T00:00:00Z", "2022-01-02T00:00:00Z", "2022-02-01T00:00:00Z"], utc=True),
        "target": [1, 0, 1],
    })
    baseline = fit_monthly_baseline(train, alpha_rows=2)
    assert baseline["global_prevalence"] == 2 / 3
    assert np.isclose(baseline["month_probabilities"]["01"], 7 / 12)
    assert baseline["month_rows"]["02"] == 1
    future = pd.DataFrame({"issue_time_utc": pd.to_datetime(["2025-01-01T00:00:00Z", "2025-03-01T00:00:00Z"], utc=True)})
    assert np.allclose(predict_monthly_baseline(future, baseline), [7 / 12, 2 / 3])


def test_logistic_candidate_is_balanced_and_produces_probabilities():
    labels = np.array([0] * 10 + [1] * 10, dtype=np.int8)
    estimator = make_estimator("lr", 7, labels, n_jobs=1)
    features = np.column_stack((np.linspace(0, 1, 20), np.r_[np.zeros(10), np.ones(10)])).astype(np.float32)
    estimator.fit(features, labels)
    predicted = estimator.predict_proba(features)[:, 1]
    assert predicted.shape == labels.shape
    assert np.isfinite(predicted).all()
    assert estimator[-1].class_weight == "balanced"


def test_validation_threshold_maximizes_recall_within_mean_daily_alert_budget():
    issue_times = pd.to_datetime(["2025-01-01T00:00:00Z"] * 20 + ["2025-01-02T00:00:00Z"] * 20, utc=True)
    probabilities = np.r_[np.linspace(1, 0.05, 20), np.linspace(1, 0.05, 20)]
    labels = np.zeros(40, dtype=np.int8)
    labels[[0, 20]] = 1
    threshold, result = choose_alert_threshold(labels, probabilities, issue_times, 0.05)
    assert result["budget_satisfied"] is True
    assert result["validation_mean_daily_alert_fraction"] <= 0.05
    assert np.sum(probabilities >= threshold) == 2
    assert result["validation_recall_at_threshold"] == 1.0


def test_recall_at_five_percent_uses_grid_id_as_stable_tie_break_and_reports_empty_days():
    issue_times = pd.to_datetime(["2025-01-01T00:00:00Z"] * 20 + ["2025-01-02T00:00:00Z"] * 20, utc=True)
    grid_ids = [f"g{i:02d}" for i in range(20)] * 2
    probabilities = np.ones(40, dtype=float) * 0.5
    labels = np.zeros(40, dtype=np.int8)
    labels[[0, 1]] = 1
    metrics = top_fraction_recall(labels, probabilities, issue_times, grid_ids, 0.05)
    assert metrics["true_positives_retrieved"] == 1
    assert metrics["recall"] == 0.5
    assert metrics["days_without_positives"] == 1
    assert metrics["grid_id_tie_break"] == "ascending"


def test_weekly_block_bootstrap_is_paired_and_reproducible():
    times = pd.date_range("2025-01-06", periods=28, freq="D", tz="UTC")
    labels = np.tile(np.array([1, 0, 0, 0], dtype=np.int8), 7)
    model = np.tile(np.array([0.9, 0.7, 0.2, 0.1]), 7)
    baseline = np.full(28, labels.mean())
    grids = np.tile(np.array(["a", "b", "c", "d"]), 7)
    first = paired_weekly_block_bootstrap(labels, model, baseline, times, grids,
                                          replicates=5, seed=11)
    second = paired_weekly_block_bootstrap(labels, model, baseline, times, grids,
                                           replicates=5, seed=11)
    assert first == second
    assert first["status"] == "complete"
    assert first["week_blocks"] == 4
    assert first["metrics"]["average_precision"]["valid_replicates"] == 5
