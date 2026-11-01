import numpy as np
import pandas as pd
import pytest

from diagnose_wildfire_seasonal_threshold import (
    capacity_policy_weekly_bootstrap,
    capacity_selection_mask,
    detailed_capacity_metrics,
    diagnostic_split_masks,
    validate_full_year_grid_coverage,
)


def test_diagnostic_split_uses_full_year_2024_and_excludes_2025():
    frame = pd.DataFrame({
        "issue_time_utc": pd.to_datetime([
            "2022-01-01T00:00:00Z", "2022-06-01T00:00:00Z",
            "2023-01-01T00:00:00Z", "2023-06-01T00:00:00Z",
            "2024-01-01T00:00:00Z", "2024-12-31T00:00:00Z",
            "2025-01-01T00:00:00Z", "2025-12-31T00:00:00Z",
        ], utc=True),
        "target": [0, 1, 0, 1, 0, 1, 0, 1],
    })

    masks = diagnostic_split_masks(frame)

    assert list(masks) == ["train", "calibration", "validation"]
    assert [int(mask.sum()) for mask in masks.values()] == [2, 2, 2]
    assert not any(mask[6:].any() for mask in masks.values())


def test_diagnostic_split_rejects_non_midnight_issue_time():
    frame = pd.DataFrame({
        "issue_time_utc": pd.to_datetime(["2024-01-01T01:00:00Z"], utc=True),
        "target": [1],
    })
    with pytest.raises(ValueError, match="utc_daily_midnight"):
        diagnostic_split_masks(frame)


def test_diagnostic_split_requires_both_classes_in_each_period():
    frame = pd.DataFrame({
        "issue_time_utc": pd.to_datetime([
            "2022-01-01T00:00:00Z", "2023-01-01T00:00:00Z",
            "2023-06-01T00:00:00Z", "2024-01-01T00:00:00Z",
            "2024-06-01T00:00:00Z",
        ], utc=True),
        "target": [1, 0, 1, 0, 1],
    })
    with pytest.raises(ValueError, match="split_invalid_train"):
        diagnostic_split_masks(frame)


def test_full_year_coverage_checks_calendar_and_cells_per_day():
    rows = []
    for year in (2022, 2023, 2024):
        for day in pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", inclusive="left", freq="D", tz="UTC"):
            rows.extend([
                {"issue_time_utc": day, "grid_id": "g1", "target": 0},
                {"issue_time_utc": day, "grid_id": "g2", "target": 1},
            ])
    frame = pd.DataFrame(rows)
    masks = diagnostic_split_masks(frame)

    coverage = validate_full_year_grid_coverage(frame, masks, expected_grid_cells=2)

    assert coverage["train"]["complete_utc_days"] == 365
    assert coverage["calibration"]["complete_utc_days"] == 365
    assert coverage["validation"]["complete_utc_days"] == 366
    assert coverage["validation"]["minimum_unique_cells_per_day"] == 2


def test_full_year_coverage_rejects_missing_validation_day():
    rows = []
    for year in (2022, 2023, 2024):
        for day in pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", inclusive="left", freq="D", tz="UTC"):
            rows.extend([
                {"issue_time_utc": day, "grid_id": "g1", "target": 0},
                {"issue_time_utc": day, "grid_id": "g2", "target": 1},
            ])
    frame = pd.DataFrame(rows)
    frame = frame.loc[frame.issue_time_utc != pd.Timestamp("2024-06-01T00:00:00Z")]
    masks = diagnostic_split_masks(frame)

    with pytest.raises(ValueError, match="calendar_coverage_incomplete_validation"):
        validate_full_year_grid_coverage(frame, masks, expected_grid_cells=2)


def test_full_year_coverage_rejects_grid_population_change_with_same_rows_per_day():
    rows = []
    for year in (2022, 2023, 2024):
        for day in pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", inclusive="left", freq="D", tz="UTC"):
            second_grid_id = "g3" if day == pd.Timestamp("2024-06-01T00:00:00Z") else "g2"
            rows.extend([
                {"issue_time_utc": day, "grid_id": "g1", "target": 0},
                {"issue_time_utc": day, "grid_id": second_grid_id, "target": 1},
            ])
    frame = pd.DataFrame(rows)
    masks = diagnostic_split_masks(frame)

    with pytest.raises(ValueError, match="grid_population_count_mismatch"):
        validate_full_year_grid_coverage(frame, masks, expected_grid_cells=2)


def test_daily_capacity_ties_break_by_grid_id_and_report_false_positives():
    probabilities = np.array([0.9, 0.8, 0.8, 0.1])
    issue_times = pd.to_datetime(["2024-01-01T00:00:00Z"] * 4, utc=True)
    grid_ids = np.array(["g1", "g4", "g2", "g3"])
    selected = capacity_selection_mask(probabilities, issue_times, grid_ids, 0.5)
    metrics = detailed_capacity_metrics(
        np.array([1, 1, 0, 0]), probabilities, issue_times, grid_ids, 0.5
    )

    assert selected.tolist() == [True, False, True, False]
    assert metrics["true_positives_retrieved"] == 1
    assert metrics["false_positive_rows"] == 1
    assert metrics["precision"] == 0.5


def test_policy_bootstrap_reports_conditional_paired_intervals():
    labels = np.array([1, 0, 0, 1, 0, 0, 1, 0], dtype=np.int8)
    probabilities = np.array([0.9, 0.8, 0.1, 0.7, 0.6, 0.2, 0.8, 0.1])
    issue_times = pd.to_datetime([
        "2024-01-01T00:00:00Z", "2024-01-01T00:00:00Z",
        "2024-01-08T00:00:00Z", "2024-01-08T00:00:00Z",
        "2024-01-15T00:00:00Z", "2024-01-15T00:00:00Z",
        "2024-01-22T00:00:00Z", "2024-01-22T00:00:00Z",
    ], utc=True)
    grid_ids = np.array(["g1", "g2"] * 4)

    result = capacity_policy_weekly_bootstrap(
        labels, probabilities, 0.75, issue_times, grid_ids,
        fraction=0.5, replicates=20, seed=7,
    )

    assert result["status"] == "complete"
    assert result["metrics"]["recall"]["valid_replicates"] == 20
    assert result["metrics"]["precision"]["valid_replicates"] == 20
    assert "selection uncertainty" in result["uncertainty_scope"]
