from __future__ import annotations

import numpy as np
import pandas as pd

from wildfire_risk_model import (SigmoidProbabilityCalibrator, evaluate,
                                 select_spatial_holdout_blocks, split_masks)


def test_temporal_splits_are_date_based_and_non_overlapping():
    frame = pd.DataFrame({"issue_time_utc": pd.to_datetime([
        "2022-12-31T00:00:00Z", "2023-01-01T00:00:00Z", "2024-06-30T00:00:00Z",
        "2024-07-01T00:00:00Z", "2025-01-01T00:00:00Z"], utc=True)})
    masks = split_masks(frame)
    assert [name for name, mask in masks.items() if mask[0]] == ["train"]
    assert [name for name, mask in masks.items() if mask[2]] == ["calibration"]
    assert [name for name, mask in masks.items() if mask[3]] == ["validation"]
    assert [name for name, mask in masks.items() if mask[4]] == ["test"]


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
