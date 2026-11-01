"""Structural contract tests; these fixtures are not empirical observations."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
import hashlib
import json
import sqlite3
import sys

import train_operational_wildfire_model as trainer
from wildfire_prospective_contracts import (
    FEATURE_AVAILABILITY_SEMANTICS,
    PREDICTOR_COLUMNS,
    candidate_contract_fields,
)


HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
HASH_D = "d" * 64
HASH_E = "e" * 64
HASH_F = "f" * 64


def _fixture_frames(tmp_path):
    issue = pd.Timestamp("2026-01-01T00:00:00Z")
    end = issue + pd.Timedelta(24, unit="h")
    proof_bundle_root = tmp_path / "bundle"
    (proof_bundle_root / "proofs").mkdir(parents=True)
    (tmp_path / "evidence").mkdir()
    outcome_path = tmp_path / "evidence" / "outcome_manifest.json"
    outcome_path.write_text('{"status":"structural fixture"}', encoding="utf-8")
    outcome_sha = hashlib.sha256(outcome_path.read_bytes()).hexdigest()
    policy = _policy()

    def make_evidence(proof_type, proof_id, grid_id, source_path, payload):
        evidence_sha = hashlib.sha256(source_path.read_bytes()).hexdigest()
        evidence_relative = source_path.relative_to(tmp_path).as_posix()
        common = {
            "schema_version": 1,
            "status": "verified",
            "proof_type": proof_type,
            "proof_id": proof_id,
            "key": {
                "grid_id": grid_id,
                "issue_time_utc": issue.isoformat(),
                "source_vintage_id": "vintage-a",
            },
            "target_window": {
                "start_inclusive_utc": issue.isoformat(),
                "end_exclusive_utc": end.isoformat(),
            },
            "outcome_manifest_sha256": outcome_sha,
            "verifier_id": policy["trusted_settlement_verifier"]["verifier_id"],
            "verifier_code_path": policy["trusted_settlement_verifier"]["verifier_code_path"],
            "verifier_code_sha256": policy["trusted_settlement_verifier"]["verifier_code_sha256"],
            "qa_policy_path": policy["viirs_qa_provenance"]["qa_policy_path"],
            "qa_policy_id": policy["viirs_qa_provenance"]["qa_policy_id"],
            "qa_policy_sha256": policy["viirs_qa_provenance"]["qa_policy_sha256"],
            "product_guide_path": policy["viirs_qa_provenance"]["product_guide_path"],
            "product_guide_sha256": policy["viirs_qa_provenance"]["product_guide_sha256"],
            "product_pairs": [{
                "source_vintage_id": "vintage-a",
                "fire_product_short_name": "VJ114",
                "fire_product_version": "002",
                "geolocation_product_short_name": "VJ103MODLL",
                "geolocation_product_version": "021",
            }],
            "source_artifacts": [
                {"path": outcome_path.relative_to(tmp_path).as_posix(),
                 "sha256": outcome_sha, "bytes": outcome_path.stat().st_size},
                {"path": evidence_relative, "sha256": evidence_sha,
                 "bytes": source_path.stat().st_size},
            ],
            "evidence_artifact": {"path": evidence_relative, "sha256": evidence_sha},
            **payload,
        }
        proof_path = proof_bundle_root / "proofs" / f"{proof_id}.json"
        proof_path.write_text(json.dumps(common, sort_keys=True), encoding="utf-8")
        return {
            "proof_artifact_path": proof_path.relative_to(proof_bundle_root).as_posix(),
            "proof_artifact_sha256": hashlib.sha256(proof_path.read_bytes()).hexdigest(),
            "evidence_artifact_path": evidence_relative,
            "evidence_artifact_sha256": evidence_sha,
            "proof_sha256": None,
        }

    keys = [
        ("grid-positive", issue, "vintage-a"),
        ("grid-negative", issue, "vintage-a"),
        ("grid-unknown", issue, "vintage-a"),
    ]
    candidates = pd.DataFrame({
        **{column: pd.Series([1.0, 2.0, 3.0], dtype="float32")
           for column in PREDICTOR_COLUMNS},
        "grid_id": [item[0] for item in keys],
        "issue_time_utc": [item[1] for item in keys],
        "source_vintage_id": [item[2] for item in keys],
        "target_start_utc": [issue] * 3,
        "target_end_exclusive_utc": [end] * 3,
        "label_detection_any": pd.Series([pd.NA] * 3, dtype="Int8"),
        "label_status": ["pending_observation"] * 3,
    })
    maturity_rows = []
    for grid_id, proof_id, available in (
        (keys[0][0], "maturity-positive-1", end + pd.Timedelta(5, unit="m")),
        (keys[1][0], "maturity-negative-1", end + pd.Timedelta(5, unit="m")),
    ):
        evidence_source = tmp_path / "evidence" / f"{proof_id}.json"
        evidence_source.write_text('{"proof":"structural fixture"}', encoding="utf-8")
        evidence_refs = make_evidence(
            "provider_maturity", proof_id, grid_id, evidence_source,
            {"provider_maturity_verified": True,
             "label_available_at_utc": available.isoformat()},
        )
        maturity_rows.append({
            "grid_id": grid_id, "issue_time_utc": issue,
            "source_vintage_id": "vintage-a", "target_start_utc": issue,
            "target_end_exclusive_utc": end, "proof_id": proof_id,
            "provider_maturity_verified": True,
            "label_available_at_utc": available,
            "provider_maturity_evidence_sha256": evidence_refs[
                "evidence_artifact_sha256"
            ],
            "outcome_manifest_sha256": outcome_sha,
            **evidence_refs,
        })
    maturity = pd.DataFrame(maturity_rows)
    maturity["proof_sha256"] = [
        trainer._canonical_proof_hash(row, trainer.MATURITY_HASH_FIELDS)
        for _, row in maturity.iterrows()
    ]
    labels = pd.DataFrame({
        "grid_id": [item[0] for item in keys],
        "issue_time_utc": [item[1] for item in keys],
        "source_vintage_id": [item[2] for item in keys],
        "target_start_utc": [issue] * 3,
        "target_end_exclusive_utc": [end] * 3,
        "label_detection_any": pd.Series([1, 0, pd.NA], dtype="Int8"),
        "label_status": ["positive_settled", "negative_settled", "unknown"],
        "label_available_at_utc": pd.Series(
            [end + pd.Timedelta(5, unit="m"), end + pd.Timedelta(5, unit="m"), pd.NaT],
            dtype="datetime64[ns, UTC]",
        ),
        "label_vintage_id": ["labels-v1"] * 3,
        "candidate_manifest_sha256": [HASH_A] * 3,
        "candidate_artifact_sha256": [HASH_B] * 3,
        "outcome_manifest_sha256": [outcome_sha] * 3,
        "maturity_proof_manifest_sha256": [HASH_D] * 3,
        "maturity_proof_id": ["maturity-positive-1", "maturity-negative-1", None],
        "maturity_proof_sha256": [maturity.proof_sha256.iloc[0],
                                  maturity.proof_sha256.iloc[1], None],
        "positive_proof_id": ["positive-proof-1", None, None],
        "positive_proof_sha256": [None, None, None],
        "opportunity_proof_id": [None, "opportunity-proof-1", None],
        "opportunity_proof_sha256": [None, None, None],
    })
    opportunity_source = tmp_path / "evidence" / "opportunity.json"
    opportunity_source.write_text('{"opportunity":"structural fixture"}', encoding="utf-8")
    opportunity_refs = make_evidence(
        "per_cell_observation_opportunity", "opportunity-proof-1", keys[1][0],
        opportunity_source, {"opportunity_complete": True},
    )
    opportunity = pd.DataFrame([{
        "grid_id": keys[1][0], "issue_time_utc": issue,
        "source_vintage_id": "vintage-a", "target_start_utc": issue,
        "target_end_exclusive_utc": end, "proof_id": "opportunity-proof-1",
        "outcome_manifest_sha256": outcome_sha, "opportunity_complete": True,
        **opportunity_refs,
    }])
    opportunity["proof_sha256"] = [
        trainer._canonical_proof_hash(row, trainer.OPPORTUNITY_HASH_FIELDS)
        for _, row in opportunity.iterrows()
    ]
    labels.loc[1, "opportunity_proof_sha256"] = opportunity.proof_sha256.iloc[0]
    positive_source = tmp_path / "evidence" / "positive.json"
    positive_source.write_text('{"positive":"structural fixture"}', encoding="utf-8")
    positive_refs = make_evidence(
        "positive_observation", "positive-proof-1", keys[0][0], positive_source,
        {"spatial_checks_verified": True, "qualifying_observation_count": 2},
    )
    positive = pd.DataFrame([{
        "grid_id": keys[0][0], "issue_time_utc": issue,
        "source_vintage_id": "vintage-a", "target_start_utc": issue,
        "target_end_exclusive_utc": end, "proof_id": "positive-proof-1",
        "outcome_manifest_sha256": outcome_sha,
        "qualifying_observation_count": 2, "spatial_checks_verified": True,
        **positive_refs,
    }])
    positive["proof_sha256"] = [
        trainer._canonical_proof_hash(row, trainer.POSITIVE_HASH_FIELDS)
        for _, row in positive.iterrows()
    ]
    labels.loc[0, "positive_proof_sha256"] = positive.proof_sha256.iloc[0]
    lineage = {"vintage-a": {
        "candidate_manifest_sha256": HASH_A,
        "candidate_artifact_sha256": HASH_B,
        "outcome_manifest_sha256": outcome_sha,
    }}
    return (candidates, labels, maturity, opportunity, positive, lineage,
            proof_bundle_root, policy, outcome_sha)


def _policy(minimum_class_rows: int = 1, *, cutoffs=None,
            minimum_issue_dates: int = 3, minimum_iso_weeks: int = 1,
            minimum_issue_groups: int = 3):
    return {
        "schema_version": 1,
        "policy_id": "operational_wildfire_evaluation_policy_v1",
        "policy_status": "active",
        "feature_contract_id": trainer.FEATURE_CONTRACT_ID,
        "label_contract_id": trainer.LABEL_CONTRACT_ID,
        "split": {
            "unit": "issue_time_utc; all source vintages at one issue time stay together",
            "ordering": "chronological_ascending",
            "partition_order": ["train", "calibration", "validation", "test"],
            "cutoffs_utc": cutoffs or {
                "calibration_start_utc": "2026-01-19T00:00:00Z",
                "validation_start_utc": "2026-01-23T00:00:00Z",
                "test_start_utc": "2026-01-27T00:00:00Z",
            },
            "cutoff_policy": (
                "freeze explicit UTC cutoffs per evaluation generation; never move a prior "
                "test vintage into training"
            ),
            "minimum_groups_per_partition": 3,
            "target_window_hours": 24,
            "purge_cross_boundary_target_windows": True,
            "require_non_overlapping_target_windows_between_partitions": True,
        },
        "class_support": {
            "minimum_positive_rows_per_partition": minimum_class_rows,
            "minimum_negative_rows_per_partition": minimum_class_rows,
            "minimum_positive_issue_groups_per_partition": minimum_issue_groups,
            "minimum_negative_issue_groups_per_partition": minimum_issue_groups,
            "minimum_positive_issue_dates_per_partition": minimum_issue_dates,
            "minimum_negative_issue_dates_per_partition": minimum_issue_dates,
            "minimum_positive_iso_weeks_per_partition": minimum_iso_weeks,
            "minimum_negative_iso_weeks_per_partition": minimum_iso_weeks,
            "training_negatives_must_be_at_least_training_positives": True,
        },
        "training": {
            "model_candidates": ["lr", "rf"],
            "unknown_label_policy": "exclude_and_record_count",
            "random_seed": 42,
            "selection_metric": "validation_average_precision",
            "probability_calibration": "sigmoid_on_calibration_partition",
            "deployment_status": "research_only_not_deployment_ready",
            "operational_use_allowed": False,
        },
        "viirs_qa_provenance": {
            "qa_policy_id": "viirs_raw_fire_mask_algorithm_qa_counting_v1",
            "qa_policy_path": "qa_policy.json",
            "qa_policy_sha256": HASH_B,
            "product_guide_path": "product_guide.pdf",
            "product_guide_sha256": HASH_C,
            "allowed_product_pairs": [
                {"fire_product_short_name": "VJ114", "fire_product_version": "002",
                 "geolocation_product_short_name": "VJ103MODLL",
                 "geolocation_product_version": "021"},
                {"fire_product_short_name": "VJ214", "fire_product_version": "002",
                 "geolocation_product_short_name": "VJ203MODLL",
                 "geolocation_product_version": "021"},
            ],
            "interpretation_limit": (
                "source provenance only; raw class and QA counts do not establish "
                "per-cell observation opportunity"
            ),
        },
        "trusted_settlement_verifier": {
            "verifier_id": "test-verifier-v1",
            "verifier_code_path": "trusted_verifier.py",
            "verifier_code_sha256": HASH_A,
            "activation": "independently_reviewed_and_pinned",
        },
    }


def _validate_fixture(frames):
    candidates, labels, maturity, opportunity, positive, lineage = frames[:6]
    proof_root, policy = frames[6], frames[7]
    return trainer.validate_label_join(
        candidates, labels, maturity, opportunity, positive, lineage,
        "labels-v1", HASH_D, proof_root, proof_root.parent, policy,
    )


def test_label_join_keeps_only_contract_settled_rows_and_excludes_unknown(tmp_path):
    frames = _fixture_frames(tmp_path)
    settled, counts = _validate_fixture(frames)

    assert len(PREDICTOR_COLUMNS) == 11
    assert set(settled.target) == {0, 1}
    assert counts == {
        "candidate_rows": 3,
        "settled_rows": 2,
        "positive_rows": 1,
        "negative_rows": 1,
        "unknown_rows_excluded": 1,
    }


def test_negative_without_exact_per_cell_opportunity_proof_is_rejected(tmp_path):
    frames = list(_fixture_frames(tmp_path))
    opportunity = frames[3]
    opportunity.loc[0, "opportunity_complete"] = False

    with pytest.raises(ValueError, match="negative_label_per_cell_opportunity_proof_invalid"):
        _validate_fixture(frames)


def test_unmatched_negative_proof_key_is_rejected(tmp_path):
    frames = list(_fixture_frames(tmp_path))
    opportunity = frames[3]
    opportunity.loc[0, "grid_id"] = "some-other-cell"

    with pytest.raises(ValueError, match="opportunity_proof_key_coverage_mismatch"):
        _validate_fixture(frames)


def test_settled_label_must_match_state_and_follow_target_window(tmp_path):
    frames = list(_fixture_frames(tmp_path))
    labels = frames[1]
    labels.loc[0, "label_available_at_utc"] = pd.Timestamp("2026-01-01T23:59:00Z")

    with pytest.raises(ValueError, match="settled_label_availability_precedes_window_end"):
        _validate_fixture(frames)

    frames = list(_fixture_frames(tmp_path / "state"))
    labels = frames[1]
    labels.loc[0, "label_detection_any"] = 0
    with pytest.raises(ValueError, match="settled_label_state_target_mismatch"):
        _validate_fixture(frames)


def _split_frame(issue_spacing_hours: int = 24, groups: int = 30) -> pd.DataFrame:
    rows = []
    first = pd.Timestamp("2026-01-01T00:00:00Z")
    for group in range(groups):
        issue = first + pd.Timedelta(group * issue_spacing_hours, unit="h")
        for label in (0, 1):
            rows.append({
                "grid_id": f"cell-{group}-{label}",
                "issue_time_utc": issue,
                "source_vintage_id": f"vintage-{group}",
                "target_start_utc": issue,
                "target_end_exclusive_utc": issue + pd.Timedelta(24, unit="h"),
                "label_available_at_utc": issue + pd.Timedelta(24, unit="h"),
                "target": label,
            })
    return pd.DataFrame(rows)


def test_split_keeps_issue_groups_whole_and_chronological():
    masks, report = trainer.assign_chronological_splits(_split_frame(), _policy(),)

    assert report["issue_groups"] == 30
    assert {name: item["issue_groups"] for name, item in report["partitions"].items()} == {
        "train": 18, "calibration": 4, "validation": 4, "test": 4,
    }
    assert all(mask.sum() > 0 for mask in masks.values())
    assert np.array_equal(np.logical_or.reduce(list(masks.values())),
                          np.ones(60, dtype=bool))


def test_six_hour_cadence_purges_boundary_crossing_target_windows():
    cutoffs = {
        "calibration_start_utc": "2026-01-19T00:00:00Z",
        "validation_start_utc": "2026-01-23T12:00:00Z",
        "test_start_utc": "2026-01-28T00:00:00Z",
    }
    masks, report = trainer.assign_chronological_splits(
        _split_frame(issue_spacing_hours=6, groups=120), _policy(cutoffs=cutoffs)
    )

    assert report["purged_issue_group_count"] == 9
    assert report["purged_rows"] == 18
    assert set(report["purged_issue_groups_by_boundary"]) == {
        "train_to_calibration", "calibration_to_validation", "validation_to_test",
    }
    assert report["partitions"]["calibration"]["issue_groups"] == 15
    assert sum(mask.sum() for mask in masks.values()) == 222


def test_asof_split_purges_late_train_labels_but_allows_late_test_labels():
    frame = _split_frame()
    late_train_issue = pd.Timestamp("2026-01-17T00:00:00Z")
    frame.loc[frame.issue_time_utc.eq(late_train_issue), "label_available_at_utc"] = (
        pd.Timestamp("2026-01-20T00:00:00Z")
    )
    test_issue = pd.Timestamp("2026-01-27T00:00:00Z")
    frame.loc[frame.issue_time_utc.eq(test_issue), "label_available_at_utc"] = (
        pd.Timestamp("2026-01-31T00:00:00Z")
    )

    masks, report = trainer.assign_chronological_splits(frame, _policy())

    assert report["late_maturity_issue_groups_by_partition"] == {
        "train": [late_train_issue.isoformat()]
    }
    assert not masks["train"][frame.issue_time_utc.eq(late_train_issue)].any()
    assert masks["test"][frame.issue_time_utc.eq(test_issue)].all()


def test_candidate_requires_exact_float32_contract_predictors():
    issue = pd.Timestamp("2026-01-01T00:00:00Z")
    frame = pd.DataFrame({
        **{name: pd.Series([1.0], dtype="float32") for name in PREDICTOR_COLUMNS},
        "grid_id": ["cell-a"], "issue_time_utc": [issue],
        "source_vintage_id": ["vintage-a"], "target_start_utc": [issue],
        "target_end_exclusive_utc": [issue + pd.Timedelta(24, unit="h")],
        "label_detection_any": pd.Series([pd.NA], dtype="Int8"),
        "weather_available_at_utc": [issue - pd.Timedelta(1, unit="m")],
        "archive_manifest_sha256": [HASH_A], "gold_manifest_sha256": [HASH_B],
    })
    manifest = {
        **candidate_contract_fields(),
        "schema_version": 1,
        "status": "candidate_only", "training_ready": False,
        "candidate_id": "vintage-a", "source_vintage_id": "vintage-a",
        "issue_time_utc": issue.isoformat(), "row_count": 1,
        "weather": {"response_received_by_issue_time": True,
                    "availability_semantics": FEATURE_AVAILABILITY_SEMANTICS},
        "source_archive": {"archive_manifest_sha256": HASH_A},
        "gold_reference": {"gold_manifest_sha256": HASH_B},
    }
    valid = trainer._validate_candidate_frame(
        frame.copy(), manifest, "vintage-a", {"rows": 1}
    )
    assert list(PREDICTOR_COLUMNS) == [
        name for name in valid.columns if name in PREDICTOR_COLUMNS
    ]

    invalid = frame.copy()
    invalid[PREDICTOR_COLUMNS[0]] = invalid[PREDICTOR_COLUMNS[0]].astype("float64")
    with pytest.raises(ValueError, match="candidate_predictor_dtype_invalid"):
        trainer._validate_candidate_frame(invalid, manifest, "vintage-a", {"rows": 1})


def test_proof_sha_fields_are_rehashed_against_confined_local_files(tmp_path):
    frames = list(_fixture_frames(tmp_path))
    maturity = frames[2]
    proof_path = frames[6] / maturity.loc[0, "proof_artifact_path"]
    proof_path.write_text('{"tampered":true}', encoding="utf-8")

    with pytest.raises(ValueError, match="row_proof_artifact_sha256_mismatch"):
        _validate_fixture(frames)


def test_split_fails_class_support_before_any_training():
    frame = _split_frame()
    boundary = pd.Timestamp("2026-01-27T00:00:00Z")
    frame.loc[frame.issue_time_utc.ge(boundary), "target"] = 0
    policy = _policy(minimum_class_rows=2)

    with pytest.raises(ValueError, match="chronological_split_positive_support_failed:test"):
        trainer.assign_chronological_splits(frame, policy)


def test_default_policy_is_blocked_until_verifier_hash_is_pinned():
    policy = trainer._read_json(
        trainer.POLICY_PATH, "evaluation_policy_invalid"
    )

    with pytest.raises(ValueError, match="evaluation_policy_inactive_or_contract_mismatch"):
        trainer._validate_policy(policy)


def test_maturity_manifest_rejects_self_consistent_but_unapproved_product_version():
    policy = _policy()
    proof = {
        "schema_version": 1,
        "proof_type": "settled_label_maturity",
        "status": "verified",
        "provider_maturity_verified": True,
        "label_vintage_id": "labels-v1",
        "verifier_id": "test-verifier-v1",
        "verifier_code_sha256": HASH_A,
        "maturity_proofs_sha256": HASH_D,
        "opportunity_proof_sha256": HASH_E,
        "positive_proof_sha256": HASH_F,
        "qa_policy_id": "viirs_raw_fire_mask_algorithm_qa_counting_v1",
        "verifier_code_path": "trusted_verifier.py",
        "qa_policy_path": "qa_policy.json",
        "qa_policy_sha256": HASH_B,
        "product_guide_path": "product_guide.pdf",
        "product_guide_sha256": HASH_C,
        "product_pairs": [{
            "source_vintage_id": "vintage-a",
            "fire_product_short_name": "VJ114",
            "fire_product_version": "003",
            "geolocation_product_short_name": "VJ103MODLL",
            "geolocation_product_version": "021",
        }],
        "verified_at_utc": "2026-02-01T00:00:00Z",
        "source_vintages": [{
            "source_vintage_id": "vintage-a",
            "outcome_manifest_sha256": HASH_C,
        }],
    }

    with pytest.raises(ValueError, match="maturity_proof_product_version_not_approved"):
        trainer._validate_proof_manifest(
            proof, policy, "labels-v1", {"vintage-a": HASH_C}, HASH_D, HASH_E, HASH_F
        )


def test_policy_hash_pins_are_verified_against_local_files(tmp_path):
    policy = _policy(minimum_class_rows=21, minimum_issue_dates=21,
                     minimum_iso_weeks=3, minimum_issue_groups=21)
    viirs = policy["viirs_qa_provenance"]
    viirs["qa_policy_path"] = "qa_policy.json"
    viirs["product_guide_path"] = "product_guide.pdf"
    for relative, digest in (("trusted_verifier.py", HASH_A),
                             ("qa_policy.json", HASH_B),
                             ("product_guide.pdf", HASH_C)):
        (tmp_path / relative).write_bytes(digest.encode("ascii"))
    policy["trusted_settlement_verifier"]["verifier_code_sha256"] = hashlib.sha256(
        (tmp_path / "trusted_verifier.py").read_bytes()
    ).hexdigest()
    viirs["qa_policy_sha256"] = hashlib.sha256(
        (tmp_path / "qa_policy.json").read_bytes()
    ).hexdigest()
    viirs["product_guide_sha256"] = hashlib.sha256(
        (tmp_path / "product_guide.pdf").read_bytes()
    ).hexdigest()

    trainer._validate_policy(policy, project_root=tmp_path)


def test_active_policy_requires_explicit_verifier_review_activation(tmp_path):
    policy = _policy(minimum_class_rows=21, minimum_issue_dates=21,
                     minimum_iso_weeks=3, minimum_issue_groups=21)
    policy["trusted_settlement_verifier"][
        "activation"
    ] = "blocked_until_independently_reviewed_verifier_hash_is_pinned"
    with pytest.raises(ValueError, match="trusted_settlement_verifier_not_pinned"):
        trainer._validate_policy(policy, project_root=tmp_path)


def test_execute_cli_reports_writes_after_output_stage_failure(monkeypatch, capsys):
    def fail_after_write_stage(*args, **kwargs):
        raise trainer.ModelTrainingError("simulated-late-output-failure", True)

    monkeypatch.setattr(trainer, "train", fail_after_write_stage)

    assert trainer.main(["--label-bundle", "bundle", "--execute"]) == 2
    report = json.loads(capsys.readouterr().out)
    assert report["writes_performed"] is True
    assert report["training_ready"] is False


def test_plan_preserves_unknown_verifier_write_status(monkeypatch, tmp_path):
    def verifier_status_unknown(*args, **kwargs):
        raise trainer.VerificationRunError("verifier-status-unknown", None)

    monkeypatch.setattr(trainer, "_load_policy", verifier_status_unknown)

    report = trainer.create_plan(tmp_path / "bundle")
    assert report["status"] == "blocked"
    assert report["writes_performed"] is None


def _training_key_fixture_inputs():
    return {
        "label_manifest_sha256": HASH_A,
        "label_artifact_sha256": HASH_B,
        "maturity_proof_manifest_sha256": HASH_C,
        "maturity_proofs_sha256": HASH_D,
        "opportunity_proof_sha256": HASH_E,
        "positive_proof_sha256": HASH_F,
        "source_lineage": {"vintage-a": {
            "candidate_manifest_sha256": HASH_A,
            "candidate_artifact_sha256": HASH_B,
            "outcome_manifest_sha256": HASH_C,
            "outcome_artifact_set_sha256": HASH_D,
        }},
    }


def _training_key_fixture_dependencies():
    return {
        "requirements_file_path": "requirements.txt",
        "requirements_file_sha256": HASH_E,
        "requirements_file_resolution": (
            "range-based declarations; exact installed versions captured here"
        ),
        "python_version": "3.12.0",
        "python_implementation": "CPython",
        "system": "Windows",
        "machine": "AMD64",
        "installed_distributions": {
            "joblib": "1.0.0", "numpy": "2.0.0", "pandas": "2.0.0",
            "pyarrow": "18.0.0", "scikit-learn": "1.0.0", "scipy": "1.0.0",
            "threadpoolctl": "3.0.0",
        },
    }


def _write_structural_completed_run(root, key, payload, holdout_cohort_sha):
    run_id = f"operational_wildfire_{key}"
    run_dir = root / run_id
    run_dir.mkdir(parents=True)
    artifact_bytes = {
        "selection_locked_before_test.json": json.dumps({
            "training_key": key,
            "evaluation_generation_id": payload["evaluation_generation_id"],
            "holdout_cohort_sha256": holdout_cohort_sha,
            "policy_sha256": payload["policy"]["policy_sha256"],
            "written_before_test_scoring": True,
        }, sort_keys=True).encode("utf-8"),
        "heldout_test.parquet": b"structural fixture; not parquet observations",
        "model.joblib": b"structural fixture; not a fitted model",
        "report.json": json.dumps({
            "training_key": key,
            "evaluation_generation_id": payload["evaluation_generation_id"],
            "holdout_cohort_sha256": holdout_cohort_sha,
            "policy_sha256": payload["policy"]["policy_sha256"],
            "predictor_columns": list(PREDICTOR_COLUMNS),
        }, sort_keys=True).encode("utf-8"),
    }
    for name, content in artifact_bytes.items():
        (run_dir / name).write_bytes(content)
    artifact_records = {
        name: {"bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}
        for name, content in artifact_bytes.items()
    }
    (run_dir / "manifest.json").write_text(json.dumps({
        "schema_version": 1,
        "model_run_id": run_id,
        "training_key": key,
        "training_key_payload": payload,
        "evaluation_generation_id": payload["evaluation_generation_id"],
        "holdout_cohort_sha256": holdout_cohort_sha,
        "status": "complete",
        "training_ready": True,
        "trainer_invoked": True,
        "provider_requests_performed": False,
        "feature_contract_id": trainer.FEATURE_CONTRACT_ID,
        "feature_contract_sha256": trainer.FEATURE_CONTRACT_SHA256,
        "label_contract_id": trainer.LABEL_CONTRACT_ID,
        "label_contract_sha256": trainer.LABEL_CONTRACT_SHA256,
        "policy_id": payload["policy"]["policy_id"],
        "policy_sha256": payload["policy"]["policy_sha256"],
        "label_manifest_sha256": payload["inputs"]["label_manifest_sha256"],
        "selection_lock_sha256": artifact_records[
            "selection_locked_before_test.json"]["sha256"],
        "artifacts": artifact_records,
    }, sort_keys=True), encoding="utf-8")
    return run_dir


def _holdout_fixture_rows():
    issue = "2026-01-01T00:00:00Z"
    return [{
        "grid_id": "grid-a",
        "issue_time_utc": issue,
        "source_vintage_id": "vintage-a",
        "target_start_utc": issue,
        "target_end_exclusive_utc": "2026-01-02T00:00:00Z",
    }]


def _holdout_fixture_digest(inputs, test_rows=None):
    import wildfire_holdout_registry as registry

    test_rows = test_rows or _holdout_fixture_rows()
    return registry.cohort_sha256(
        test_rows, inputs["source_lineage"]
    )


def _initialize_completed_holdout_registry(tmp_path, root, key, payload, inputs,
                                           holdout_cohort_sha, test_rows=None,
                                           current_rows=None):
    import wildfire_holdout_registry as registry

    test_rows = test_rows or _holdout_fixture_rows()
    current_rows = current_rows or test_rows
    db_path = tmp_path / "holdout.sqlite3"
    registry.initialize_registry(db_path)
    registry.reserve_test_cohort(
        db_path,
        generation_id=payload["evaluation_generation_id"],
        training_key=key,
        policy_sha256=payload["policy"]["policy_sha256"],
        label_manifest_sha256=inputs["label_manifest_sha256"],
        test_rows=test_rows,
        current_input_rows=current_rows,
        source_lineage=inputs["source_lineage"],
    )
    run_id = f"operational_wildfire_{key}"
    manifest_path = root / run_id / "manifest.json"
    registry.complete_reservation(
        db_path,
        generation_id=payload["evaluation_generation_id"],
        training_key=key,
        manifest_path=manifest_path,
        model_root=root,
    )
    return db_path


def _training_frame_fixture():
    rows = []
    labels = [0, 1] * 4
    for index, label in enumerate(labels):
        issue = pd.Timestamp("2026-01-01T00:00:00Z") + pd.Timedelta(index, unit="D")
        rows.append({
            **{
                column: np.float32((index + 1) / 10)
                for column in PREDICTOR_COLUMNS
            },
            "grid_id": "grid-a",
            "issue_time_utc": issue,
            "source_vintage_id": "vintage-a",
            "target_start_utc": issue,
            "target_end_exclusive_utc": issue + pd.Timedelta(24, unit="h"),
            "target": np.int8(label),
            "label_status": "positive_settled" if label else "negative_settled",
        })
    return pd.DataFrame(rows)


def test_training_key_is_deterministic_and_binds_inputs_policy_seed_code_and_requirements():
    inputs = _training_key_fixture_inputs()
    policy = _policy()
    code_hashes = {
        "trainer_sha256": HASH_A,
        "model_module_sha256": HASH_B,
        "calibration_module_sha256": HASH_C,
        "holdout_registry_sha256": HASH_E,
    }
    dependency_snapshot = _training_key_fixture_dependencies()
    payload = trainer._training_key_payload(
        inputs, policy, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    )
    key = trainer._training_key(payload)
    assert key == trainer._training_key(trainer._training_key_payload(
        inputs, policy, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    ))
    assert len(key) == 64
    assert payload["evaluation_generation_id"] == trainer._canonical_domain_hash(
        "wildfire-evaluation-generation-v1", {
            "generation_protocol": "wildfire_fixed_utc_grouped_24h_purged_v1",
            "policy_id": policy["policy_id"],
            "cutoffs_utc": policy["split"]["cutoffs_utc"],
        }
    )

    changed_inputs = _training_key_fixture_inputs()
    changed_inputs["label_artifact_sha256"] = "1" * 64
    assert trainer._training_key(trainer._training_key_payload(
        changed_inputs, policy, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    )) != key
    assert trainer._training_key(trainer._training_key_payload(
        inputs, policy, HASH_D, seed=43, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    )) != key
    changed_code = {**code_hashes, "calibration_module_sha256": "2" * 64}
    assert trainer._training_key(trainer._training_key_payload(
        inputs, policy, HASH_D, seed=42, worker_count=2,
        code_hashes=changed_code, dependency_snapshot=dependency_snapshot,
    )) != key
    changed_dependencies = {**dependency_snapshot,
                            "requirements_file_sha256": "3" * 64}
    assert trainer._training_key(trainer._training_key_payload(
        inputs, policy, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=changed_dependencies,
    )) != key
    changed_cutoffs = _policy(cutoffs={
        "calibration_start_utc": "2026-01-18T00:00:00Z",
        "validation_start_utc": "2026-01-23T00:00:00Z",
        "test_start_utc": "2026-01-27T00:00:00Z",
    })
    changed_generation = trainer._training_key_payload(
        inputs, changed_cutoffs, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    )
    assert changed_generation["evaluation_generation_id"] != payload[
        "evaluation_generation_id"
    ]
    changed_trust_policy = _policy()
    changed_trust_policy["viirs_qa_provenance"]["qa_policy_sha256"] = "4" * 64
    changed_trust_payload = trainer._training_key_payload(
        inputs, changed_trust_policy, HASH_D, seed=42, worker_count=2,
        code_hashes=code_hashes, dependency_snapshot=dependency_snapshot,
    )
    assert trainer._training_key(changed_trust_payload) != key
    assert changed_trust_payload["evaluation_generation_id"] == payload[
        "evaluation_generation_id"
    ]


def test_training_key_captures_existing_requirements_file_and_runtime_versions(
        monkeypatch):
    monkeypatch.setattr(trainer, "package_version", lambda name: "9.9.9")
    payload = trainer._training_key_payload(
        _training_key_fixture_inputs(), _policy(), HASH_D, seed=42, worker_count=1,
        code_hashes={
            "trainer_sha256": HASH_A,
            "model_module_sha256": HASH_B,
            "calibration_module_sha256": HASH_C,
            "holdout_registry_sha256": HASH_E,
        },
    )
    dependencies = payload["dependencies"]
    assert dependencies["requirements_file_path"] == "requirements.txt"
    assert dependencies["requirements_file_sha256"] == trainer._sha256(
        trainer.ROOT / "requirements.txt"
    )
    assert dependencies["requirements_file_resolution"].startswith(
        "range-based declarations"
    )
    assert {"numpy", "pandas", "pyarrow", "scikit-learn"}.issubset(
        dependencies["installed_distributions"]
    )


def test_completed_run_requires_manifest_identity_and_all_artifact_hashes(
        monkeypatch, tmp_path):
    monkeypatch.setattr(trainer, "MODEL_ROOT", tmp_path / "models")
    root = trainer.MODEL_ROOT
    root.mkdir()
    policy = _policy()
    payload = trainer._training_key_payload(
        _training_key_fixture_inputs(), policy, HASH_D, seed=42,
        worker_count=2, code_hashes={
            "trainer_sha256": HASH_A,
            "model_module_sha256": HASH_B,
            "calibration_module_sha256": HASH_C,
            "holdout_registry_sha256": HASH_E,
        },
        dependency_snapshot=_training_key_fixture_dependencies(),
    )
    key = trainer._training_key(payload)
    inputs = _training_key_fixture_inputs()
    holdout_cohort_sha = _holdout_fixture_digest(inputs)
    run_dir = _write_structural_completed_run(root, key, payload, holdout_cohort_sha)
    db_path = _initialize_completed_holdout_registry(
        tmp_path, root, key, payload, inputs, holdout_cohort_sha
    )
    monkeypatch.setattr(trainer, "HOLDOUT_REGISTRY_PATH", db_path)
    current_rows = _holdout_fixture_rows()
    test_rows = _holdout_fixture_rows()

    valid = trainer._existing_run_result(
        run_dir, key, payload, holdout_cohort_sha256=holdout_cohort_sha,
        current_input_rows=current_rows, test_rows=test_rows,
        source_lineage=inputs["source_lineage"],
    )
    assert valid.status == "already_trained"
    assert valid.writes_performed is False
    assert run_dir.name == f"operational_wildfire_{key}"

    (run_dir / "heldout_test.parquet").write_bytes(b"tampered")
    tampered = trainer._existing_run_result(
        run_dir, key, payload, holdout_cohort_sha256=holdout_cohort_sha,
        current_input_rows=current_rows, test_rows=test_rows,
        source_lineage=inputs["source_lineage"],
    )
    assert tampered.status == "review_required"
    assert tampered.blocker == "completed_run_artifact_hash_mismatch"


def test_conflicting_or_incomplete_same_key_directory_requires_review(
        monkeypatch, tmp_path):
    monkeypatch.setattr(trainer, "MODEL_ROOT", tmp_path / "models")
    trainer.MODEL_ROOT.mkdir()
    policy = _policy()
    payload = trainer._training_key_payload(
        _training_key_fixture_inputs(), policy, HASH_D, seed=42,
        worker_count=2, code_hashes={
            "trainer_sha256": HASH_A,
            "model_module_sha256": HASH_B,
            "calibration_module_sha256": HASH_C,
            "holdout_registry_sha256": HASH_E,
        },
        dependency_snapshot={
            "requirements_file_path": "requirements.txt",
            "requirements_file_sha256": HASH_E,
            "requirements_file_resolution": (
                "range-based declarations; exact installed versions captured here"
            ),
            "python_version": "3.12.0", "python_implementation": "CPython",
            "system": "Windows", "machine": "AMD64",
            "installed_distributions": {"numpy": "2.0.0"},
        },
    )
    key = trainer._training_key(payload)
    holdout_cohort_sha = _holdout_fixture_digest(_training_key_fixture_inputs())
    run_dir = _write_structural_completed_run(
        trainer.MODEL_ROOT, key, payload, holdout_cohort_sha
    )
    manifest_path = run_dir / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["training_key"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    conflict = trainer._existing_run_result(
        run_dir, key, payload, holdout_cohort_sha256=holdout_cohort_sha,
        current_input_rows=_holdout_fixture_rows(),
        test_rows=_holdout_fixture_rows(),
        source_lineage=_training_key_fixture_inputs()["source_lineage"],
    )
    assert conflict.status == "review_required"
    assert conflict.blocker == "completed_run_identity_mismatch"

    incomplete_key = "9" * 64
    incomplete_dir = trainer.MODEL_ROOT / f"operational_wildfire_{incomplete_key}"
    incomplete_dir.mkdir()
    incomplete = trainer._existing_run_result(
        incomplete_dir, incomplete_key, payload,
        holdout_cohort_sha256=holdout_cohort_sha,
        current_input_rows=_holdout_fixture_rows(),
        test_rows=_holdout_fixture_rows(),
        source_lineage=_training_key_fixture_inputs()["source_lineage"],
    )
    assert incomplete.status == "review_required"


def test_train_returns_already_trained_without_fitting_and_never_overwrites(
        monkeypatch, tmp_path):
    policy = _policy()
    inputs = _training_key_fixture_inputs()
    monkeypatch.setattr(
        trainer, "_runtime_dependency_snapshot", _training_key_fixture_dependencies
    )
    key_payload = trainer._training_key_payload(
        inputs, policy, HASH_D, seed=42, worker_count=1,
    )
    key = trainer._training_key(key_payload)
    model_root = tmp_path / "models"
    model_root.mkdir()
    row = _holdout_fixture_rows()[0]
    holdout_data = pd.DataFrame([{
        **row, **{column: np.float32(0.1) for column in PREDICTOR_COLUMNS},
        "target": np.int8(1), "label_status": "positive_settled",
    }])
    holdout_sha = _holdout_fixture_digest(inputs)
    run_dir = _write_structural_completed_run(
        model_root, key, key_payload, holdout_sha
    )
    db_path = _initialize_completed_holdout_registry(
        tmp_path, model_root, key, key_payload, inputs, holdout_sha
    )
    monkeypatch.setattr(trainer, "HOLDOUT_REGISTRY_PATH", db_path)
    monkeypatch.setattr(trainer, "MODEL_ROOT", model_root)
    monkeypatch.setattr(trainer, "_load_policy", lambda path: (policy, HASH_D))
    monkeypatch.setattr(trainer, "_load_label_bundle",
                        lambda *args: (holdout_data.copy(), inputs))
    monkeypatch.setattr(trainer, "assign_chronological_splits",
                        lambda *args: ({"test": np.array([True])}, {}))
    monkeypatch.setitem(__import__("sys").modules, "wildfire_risk_model", None)

    result = trainer.train(tmp_path / "bundle", n_jobs=1)
    assert result.status == "already_trained"
    assert result.training_key == key
    assert result.path == run_dir

    original_manifest = (run_dir / "manifest.json").read_bytes()
    original_lock = (run_dir / "selection_locked_before_test.json").read_bytes()
    (run_dir / "model.joblib").write_bytes(b"conflicting structural artifact")
    review = trainer.train(tmp_path / "bundle", n_jobs=1)
    assert review.status == "review_required"
    assert review.writes_performed is False
    assert (run_dir / "manifest.json").read_bytes() == original_manifest
    assert (run_dir / "selection_locked_before_test.json").read_bytes() == original_lock


def test_train_without_registry_fails_before_importing_model_or_writing(
        monkeypatch, tmp_path):
    policy = _policy()
    inputs = _training_key_fixture_inputs()
    model_root = tmp_path / "models"
    registry_path = tmp_path / "missing-registry.sqlite3"
    monkeypatch.setattr(trainer, "MODEL_ROOT", model_root)
    monkeypatch.setattr(trainer, "HOLDOUT_REGISTRY_PATH", registry_path)
    monkeypatch.setattr(trainer, "_load_policy", lambda path: (policy, HASH_D))
    monkeypatch.setattr(trainer, "_load_label_bundle",
                        lambda *args: (_training_frame_fixture(), inputs))
    monkeypatch.setattr(
        trainer, "_runtime_dependency_snapshot", _training_key_fixture_dependencies
    )
    monkeypatch.setattr(
        trainer, "assign_chronological_splits",
        lambda data, policy: ({"test": np.array([False] * 6 + [True, True])}, {}),
    )
    monkeypatch.setitem(sys.modules, "wildfire_risk_model", None)

    result = trainer.train(tmp_path / "bundle", n_jobs=1)

    assert result.status == "review_required"
    assert result.blocker == "registry_missing"
    assert result.trainer_invoked is False
    assert result.writes_performed is False
    assert not registry_path.exists()
    assert not model_root.exists()


def test_train_reserves_before_fit_and_keeps_reservation_after_fit_failure(
        monkeypatch, tmp_path):
    import wildfire_holdout_registry as registry

    policy = _policy()
    inputs = _training_key_fixture_inputs()
    model_root = tmp_path / "models"
    registry_path = tmp_path / "holdout.sqlite3"
    registry.initialize_registry(registry_path)
    monkeypatch.setattr(trainer, "MODEL_ROOT", model_root)
    monkeypatch.setattr(trainer, "HOLDOUT_REGISTRY_PATH", registry_path)
    monkeypatch.setattr(trainer, "_load_policy", lambda path: (policy, HASH_D))
    monkeypatch.setattr(trainer, "_load_label_bundle",
                        lambda *args: (_training_frame_fixture(), inputs))
    monkeypatch.setattr(
        trainer, "_runtime_dependency_snapshot", _training_key_fixture_dependencies
    )
    masks = {
        "train": np.array([True, True, False, False, False, False, False, False]),
        "calibration": np.array([False, False, True, True, False, False, False, False]),
        "validation": np.array([False, False, False, False, True, True, False, False]),
        "test": np.array([False, False, False, False, False, False, True, True]),
    }
    monkeypatch.setattr(trainer, "assign_chronological_splits",
                        lambda data, policy: (masks, {}))

    class FailingEstimator:
        def fit(self, features, labels):
            connection = sqlite3.connect(registry_path)
            event_types = connection.execute(
                "SELECT event_type FROM registry_events ORDER BY event_sequence"
            ).fetchall()
            connection.close()
            assert event_types == [("reserved",)]
            raise ValueError("injected_fit_failure")

    model_module = type("ModelModule", (), {
        "make_estimator": staticmethod(
            lambda *args, **kwargs: FailingEstimator()
        ),
    })
    monkeypatch.setitem(sys.modules, "wildfire_risk_model", model_module)

    with pytest.raises(trainer.ModelTrainingError) as error:
        trainer.train(tmp_path / "bundle", n_jobs=1)

    assert error.value.trainer_invoked is True
    assert error.value.writes_performed is True
    assert registry.verify_registry(registry_path)["status"] == "valid"
    connection = sqlite3.connect(registry_path)
    event_types = connection.execute(
        "SELECT event_type FROM registry_events ORDER BY event_sequence"
    ).fetchall()
    connection.close()
    assert event_types == [("reserved",)]
    assert not model_root.exists()


def test_execute_cli_reports_already_trained(capsys, monkeypatch, tmp_path):
    result = trainer.TrainingRunResult(
        status="already_trained", path=tmp_path / "completed-run",
        training_key=HASH_A, writes_performed=False,
    )
    monkeypatch.setattr(trainer, "train", lambda *args, **kwargs: result)

    assert trainer.main(["--label-bundle", "bundle", "--execute"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["status"] == "already_trained"
    assert report["training_key"] == HASH_A
    assert report["writes_performed"] is False


def _complete_bundle_manifest(bundle_id: str, created_at: str) -> dict:
    return {
        "schema_version": 1,
        "status": "complete",
        "labels_assigned": True,
        "training_ready": True,
        "bundle_id": bundle_id,
        "created_at_utc": created_at,
        "feature_contract_id": trainer.FEATURE_CONTRACT_ID,
        "feature_contract_sha256": trainer.FEATURE_CONTRACT_SHA256,
        "label_contract_id": trainer.LABEL_CONTRACT_ID,
        "label_contract_sha256": trainer.LABEL_CONTRACT_SHA256,
    }


def test_latest_label_bundle_discovery_selects_newest_complete(tmp_path):
    root = tmp_path / "labels"
    for bundle_id, created_at, status in (
        ("older", "2026-10-01T00:00:00Z", "complete"),
        ("newer", "2026-10-02T00:00:00Z", "complete"),
        ("incomplete", "2026-10-03T00:00:00Z", "building"),
    ):
        bundle_dir = root / bundle_id
        bundle_dir.mkdir(parents=True)
        payload = _complete_bundle_manifest(bundle_id, created_at)
        payload["status"] = status
        (bundle_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")

    result = trainer.discover_latest_label_bundle(root)

    assert result["status"] == "found"
    assert result["bundle_id"] == "newer"
    assert result["bundle_path"] == str((root / "newer").resolve())
    assert result["writes_performed"] is False
    assert result["provider_requests_performed"] is False


def test_latest_label_bundle_discovery_rejects_timestamp_tie(tmp_path):
    root = tmp_path / "labels"
    for bundle_id in ("bundle_a", "bundle_b"):
        bundle_dir = root / bundle_id
        bundle_dir.mkdir(parents=True)
        (bundle_dir / "manifest.json").write_text(json.dumps(
            _complete_bundle_manifest(bundle_id, "2026-10-02T00:00:00Z")
        ), encoding="utf-8")

    result = trainer.discover_latest_label_bundle(root)

    assert result["status"] == "review_required"
    assert result["blocker"] == "latest_label_bundle_timestamp_ambiguous"


def test_latest_label_bundle_discovery_blocks_complete_identity_mismatch(tmp_path):
    root = tmp_path / "labels"
    bundle_dir = root / "bundle_a"
    bundle_dir.mkdir(parents=True)
    payload = _complete_bundle_manifest("bundle_a", "2026-10-02T00:00:00Z")
    payload["label_contract_sha256"] = "0" * 64
    (bundle_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")

    result = trainer.discover_latest_label_bundle(root)

    assert result["status"] == "review_required"
    assert result["blocker"] == "complete_label_bundle_identity_invalid"


def test_latest_label_bundle_discovery_missing_root_is_read_only(tmp_path):
    result = trainer.discover_latest_label_bundle(tmp_path / "absent")

    assert result["status"] == "not_found"
    assert result["writes_performed"] is False
    assert result["trainer_invoked"] is False
