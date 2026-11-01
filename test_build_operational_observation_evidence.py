from __future__ import annotations

import pandas as pd
import pytest

import build_operational_observation_evidence as evidence
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    candidate_contract_fields,
)


ISSUE = pd.Timestamp("2026-10-31T00:00:00Z")
TARGET_END = ISSUE + pd.Timedelta(24, unit="h")
ARCHIVE_ID = "vintage_test_001"
SNAPSHOT_ID = "outcome_test_001"
GOLD_REFERENCE = {
    "gold_run_id": "risk_test_001",
    "gold_manifest_sha256": "a" * 64,
    "gold_grid_sha256": "b" * 64,
}


def _inputs() -> dict:
    candidate = pd.DataFrame({
        "grid_id": ["cell-a", "cell-b"],
        "issue_time_utc": [ISSUE, ISSUE],
        "target_start_utc": [ISSUE, ISSUE],
        "target_end_exclusive_utc": [TARGET_END, TARGET_END],
        "source_vintage_id": [ARCHIVE_ID, ARCHIVE_ID],
        "gold_run_id": [GOLD_REFERENCE["gold_run_id"]] * 2,
        "gold_manifest_sha256": [GOLD_REFERENCE["gold_manifest_sha256"]] * 2,
        "gold_grid_sha256": [GOLD_REFERENCE["gold_grid_sha256"]] * 2,
        "label_detection_any": pd.array([pd.NA, pd.NA], dtype="Int8"),
        "label_available_at_utc": pd.Series([pd.NaT, pd.NaT], dtype="datetime64[ns, UTC]"),
        "label_vintage_id": pd.Series([pd.NA, pd.NA], dtype="string"),
        "training_ready": [False, False],
    })
    observations = pd.DataFrame({
        "acq_datetime_utc": [ISSUE + pd.Timedelta(6, unit="h"),
                             ISSUE + pd.Timedelta(9, unit="h")],
        "grid_id": ["cell-a", "cell-b"],
        "study_region_membership_verified": [True, True],
        "study_region_membership": ["inside_study_region", "inside_study_region"],
        "worldcover_point_class_verified": [True, True],
        "worldcover_point_class": [10, 10],
        "gold_forest_cell_eligible": [True, False],
        "grid_assignment_status": ["grid_cell_index_match"] * 2,
        "gold_positive_condition_status": [
            "observed_positive_condition_met", "gold_cell_below_forest_threshold",
        ],
        "observation_meets_gold_positive_conditions": [True, False],
    })
    candidate_manifest = {
        "schema_version": 1,
        **candidate_contract_fields(),
        "candidate_id": ARCHIVE_ID,
        "status": "candidate_only",
        "training_ready": False,
        "issue_time_utc": ISSUE.isoformat(),
        "weather": {
            "response_received_at_utc": "2026-10-30T23:50:00+00:00",
            "response_received_by_issue_time": True,
            "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS,
        },
        "target_window": {
            "start_inclusive_utc": ISSUE.isoformat(),
            "end_exclusive_utc": TARGET_END.isoformat(),
        },
        "source_archive": {"archive_id": ARCHIVE_ID},
        "gold_reference": GOLD_REFERENCE,
    }
    outcome_manifest = {
        "archive_id": ARCHIVE_ID,
        "snapshot_id": SNAPSHOT_ID,
        "status": "complete",
        "labels_assigned": False,
        "training_ready": False,
        "target_window_unique_record_count": len(observations),
        "source_forecast_vintage": {
            "archive_id": ARCHIVE_ID,
            "issue_time_utc": ISSUE.isoformat(),
            "target_end_exclusive_utc": TARGET_END.isoformat(),
        },
    }
    inputs = {
        "archive_id": ARCHIVE_ID,
        "snapshot_id": SNAPSHOT_ID,
        "candidate_path": object(),
        "candidate_manifest": candidate_manifest,
        "candidate_manifest_sha256": "c" * 64,
        "candidate_artifact": {"sha256": "d" * 64},
        "outcome_dir": object(),
        "outcome_manifest": outcome_manifest,
        "outcome_manifest_sha256": "e" * 64,
        "observation_path": object(),
        "observation_artifact": {"path": "outcome.csv", "sha256": "f" * 64},
        "source_manifest_sha256": "1" * 64,
        "gold_reference": GOLD_REFERENCE,
    }
    return {"inputs": inputs, "candidate": candidate, "observations": observations}


def _build(monkeypatch, *, inputs=None, candidate=None, observations=None):
    values = _inputs()
    inputs = inputs or values["inputs"]
    candidate = candidate if candidate is not None else values["candidate"]
    observations = observations if observations is not None else values["observations"]
    monkeypatch.setattr(evidence.pd, "read_parquet", lambda _path: candidate.copy())
    monkeypatch.setattr(evidence.pd, "read_csv", lambda _path: observations.copy())
    return evidence._build_frame(inputs)


def test_materializes_positive_evidence_without_assigning_labels(monkeypatch):
    frame, summary = _build(monkeypatch)

    assert frame.observed_positive_evidence.tolist() == [True, False]
    assert frame.observed_positive_observation_count.tolist() == [1, 0]
    assert frame.observed_positive_evidence_status.iloc[1] == (
        "no_qualifying_observation_not_a_negative_label"
    )
    assert frame.label_detection_any.isna().all()
    assert frame.label_available_at_utc.isna().all()
    assert frame.training_ready.eq(False).all()
    assert summary["qualifying_positive_observations"] == 1
    assert summary["negative_labels_assigned"] is False
    assert summary["training_ready"] is False


def test_positive_evidence_requires_all_gold_spatial_checks(monkeypatch):
    values = _inputs()
    observations = values["observations"]
    observations.loc[0, "worldcover_point_class"] = 20

    with pytest.raises(ValueError, match="positive_observation_flag_status_or_spatial_checks_inconsistent"):
        _build(monkeypatch, observations=observations)


@pytest.mark.parametrize("false_value", [False, pd.NA])
def test_false_or_null_flag_with_all_spatial_checks_positive_is_rejected(
    monkeypatch, false_value,
):
    values = _inputs()
    observations = values["observations"]
    observations["observation_meets_gold_positive_conditions"] = (
        observations.observation_meets_gold_positive_conditions.astype("object")
    )
    observations.loc[0, "observation_meets_gold_positive_conditions"] = false_value

    with pytest.raises(ValueError, match="positive_observation_flag_status_or_spatial_checks_inconsistent"):
        _build(monkeypatch, observations=observations)


def test_observations_outside_exact_target_window_are_rejected(monkeypatch):
    values = _inputs()
    observations = values["observations"]
    observations.loc[0, "acq_datetime_utc"] = TARGET_END

    with pytest.raises(ValueError, match="outcome_observation_outside_target_window"):
        _build(monkeypatch, observations=observations)


@pytest.mark.parametrize("timestamp_field", ["candidate", "outcome"])
def test_naive_timestamps_are_rejected(monkeypatch, timestamp_field):
    values = _inputs()
    if timestamp_field == "candidate":
        candidate = values["candidate"]
        candidate["issue_time_utc"] = "2026-10-31 00:00:00"
        with pytest.raises(ValueError, match="candidate_row_issue_time_not_utc"):
            _build(monkeypatch, candidate=candidate)
    else:
        observations = values["observations"]
        observations["acq_datetime_utc"] = observations.acq_datetime_utc.astype("object")
        observations.loc[0, "acq_datetime_utc"] = "2026-10-31 06:00:00"
        with pytest.raises(ValueError, match="outcome_observation_time_not_utc"):
            _build(monkeypatch, observations=observations)


def test_existing_candidate_labels_are_rejected(monkeypatch):
    values = _inputs()
    candidate = values["candidate"]
    candidate.loc[0, "label_detection_any"] = 1

    with pytest.raises(ValueError, match="candidate_contains_canonical_labels"):
        _build(monkeypatch, candidate=candidate)


def test_partial_local_write_reports_possible_side_effects(monkeypatch, tmp_path):
    values = _inputs()
    monkeypatch.setattr(evidence, "ROOT", tmp_path)
    monkeypatch.setattr(
        evidence, "EVIDENCE_ROOT",
        tmp_path / "data" / "wildfire_refresh" / "operational_observation_evidence",
    )
    monkeypatch.setattr(evidence, "_verified_inputs", lambda *_args: values["inputs"])
    monkeypatch.setattr(evidence, "_build_frame", lambda _inputs: (
        pd.DataFrame({"grid_id": ["cell-a"]}), {"candidate_rows": 1}
    ))

    def fail_parquet(self, *_args, **_kwargs):
        raise OSError("simulated local disk write failure")

    monkeypatch.setattr(pd.DataFrame, "to_parquet", fail_parquet)

    with pytest.raises(evidence.EvidenceWriteError) as error:
        evidence.execute(ARCHIVE_ID, SNAPSHOT_ID)

    assert error.value.side_effects_may_have_occurred is True


def test_standalone_cli_reports_partial_write_side_effects(monkeypatch, capsys):
    def fail_write(_archive_id, _snapshot_id):
        raise evidence.EvidenceWriteError("local write failed")

    monkeypatch.setattr(evidence, "execute", fail_write)

    result = evidence.main([
        "--archive-id", ARCHIVE_ID, "--snapshot-id", SNAPSHOT_ID, "--execute",
    ])

    assert result == 2
    assert '"writes_or_network_requests_performed": true' in capsys.readouterr().err
