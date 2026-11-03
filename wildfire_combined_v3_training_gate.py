"""Fail-closed readiness gate for a future combined-v3 trainer.

This module evaluates pinned preflight output and trust gates only. It never
loads rows, fits a model, scores candidates, or grants training authorization;
the v3 trainer and trusted source/label verifiers are not implemented yet.
"""
from __future__ import annotations

import re
from typing import Any


GATE_ID = "wildfire_combined_v3_trainer_preflight_gate"
REQUIRED_VERIFIER_PINS = (
    "source_asof_and_completeness_verifier",
    "settled_label_verifier",
    "candidate_issue_inventory_verifier",
    "chronological_split_and_target_purge_verifier",
    "candidate_label_crosswalk_adapter",
)
REQUIRED_ACCEPTANCE = (
    "source_asof_verified",
    "candidate_inventory_completeness_verified",
    "settled_labels_verified",
    "maturity_and_opportunity_proofs_verified",
    "class_support_verified",
    "model_matrix_preparation_ready",
)
SIDE_EFFECT_FLAGS = (
    "trainer_invoked",
    "model_deserialized",
    "scores_computed",
    "provider_requests_performed",
    "network_requests_performed",
    "writes_performed",
)
SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
REQUIRED_CUTOFFS = (
    "train_start_utc",
    "train_end_exclusive_utc",
    "calibration_start_utc",
    "validation_start_utc",
    "test_start_utc",
    "test_end_exclusive_utc",
)


def _add(blockers: list[str], code: str) -> None:
    if code not in blockers:
        blockers.append(code)


def evaluate_training_readiness(
    preflight: Any,
    policy: Any,
    cohort: Any,
) -> dict[str, Any]:
    """Return a diagnostic decision; never authorize or invoke the trainer."""
    blockers: list[str] = []
    if not isinstance(preflight, dict):
        return _blocked("preflight_result_invalid")
    if not isinstance(policy, dict):
        return _blocked("evaluation_policy_invalid")
    if not isinstance(cohort, dict):
        return _blocked("cohort_binding_invalid")

    plan_blockers = preflight.get("blockers")
    if not isinstance(plan_blockers, list):
        _add(blockers, "preflight_blocker_list_invalid")
    elif plan_blockers:
        _add(blockers, "preflight_has_blockers")

    if preflight.get("status") != "readiness_computed_execution_disabled":
        _add(blockers, "preflight_not_ready")
    if policy.get("policy_status") != "approved_active":
        _add(blockers, "evaluation_policy_not_approved_active")
    if policy.get("training_allowed") is not True:
        _add(blockers, "evaluation_policy_training_not_allowed")
    split = policy.get("split")
    cutoffs = split.get("cutoffs_utc") if isinstance(split, dict) else None
    if not isinstance(cutoffs, dict):
        _add(blockers, "split_cutoffs_missing")
    else:
        for cutoff_name in REQUIRED_CUTOFFS:
            if (not isinstance(cutoffs.get(cutoff_name), str)
                    or not cutoffs.get(cutoff_name)):
                _add(blockers, f"split_cutoff_{cutoff_name}_not_frozen")

    if cohort.get("status") != "approved_active":
        _add(blockers, "cohort_not_approved_active")
    authorization = cohort.get("authorization")
    if (not isinstance(authorization, dict)
            or authorization.get("training_allowed") is not True):
        _add(blockers, "cohort_training_not_authorized")
    adapter_contract = cohort.get("candidate_label_crosswalk_adapter")
    if (not isinstance(adapter_contract, dict)
            or adapter_contract.get("training_allowed") is not True):
        _add(blockers, "candidate_label_adapter_not_authorized")

    training_contract = cohort.get("training_gate")
    if not isinstance(training_contract, dict):
        training_contract = {}
        _add(blockers, "training_gate_contract_invalid")
    if training_contract.get("trainer_integration_status") != "implemented_and_reviewed":
        _add(blockers, "v3_trainer_not_implemented_and_reviewed")
    if training_contract.get("blocked_until_real_verified_bundles_and_trusted_verifiers_exist") is True:
        _add(blockers, "real_verified_bundles_or_trusted_verifiers_missing")
    gate_contract = training_contract.get("preflight_gate")
    if not isinstance(gate_contract, dict):
        _add(blockers, "trainer_preflight_gate_contract_missing")
    else:
        if gate_contract.get("gate_id") != GATE_ID:
            _add(blockers, "trainer_preflight_gate_identity_invalid")
        if gate_contract.get("activation") != "local_diagnostic_only":
            _add(blockers, "trainer_preflight_gate_activation_invalid")
        if gate_contract.get("training_authorization_capability") is not False:
            _add(blockers, "trainer_preflight_gate_authority_must_remain_disabled")
        _add(blockers, "trainer_preflight_gate_is_diagnostic_only")

    pin_audit = preflight.get("verifier_pin_audit")
    if not isinstance(pin_audit, dict):
        _add(blockers, "verifier_pin_audit_invalid")
        pin_audit = {}
    for name in REQUIRED_VERIFIER_PINS:
        item = pin_audit.get(name)
        if not isinstance(item, dict):
            _add(blockers, f"{name}_pin_audit_missing")
            continue
        if item.get("source_file_hash_matches") is not True:
            _add(blockers, f"{name}_code_pin_not_matched")
        if item.get("activation_approved") is not True:
            _add(blockers, f"{name}_not_approved_active")

    source = preflight.get("source_verification")
    source_audit = preflight.get("source_verification_receipt_audit")
    if not isinstance(source, dict):
        _add(blockers, "source_verification_missing")
    else:
        if source.get("status") != "verified":
            _add(blockers, "source_verification_not_trusted")
        for flag in (
            "source_asof_verified",
            "candidate_inventory_completeness_verified",
            "fire_history_completeness_verified",
            "trusted_availability_evidence_validated",
            "training_authorized",
        ):
            if source.get(flag) is not True:
                _add(blockers, f"source_{flag}_not_verified")
    if not isinstance(source_audit, dict) or source_audit.get("valid") is not True:
        _add(blockers, "source_receipt_audit_invalid")

    inventory = preflight.get("candidate_inventory")
    if not isinstance(inventory, dict):
        _add(blockers, "candidate_inventory_missing")
    else:
        if inventory.get("status") != "verified":
            _add(blockers, "candidate_inventory_computed_not_verified")
        for flag in ("complete_local_root_scan", "source_evidence_reverified"):
            if inventory.get(flag) is not True:
                _add(blockers, f"candidate_inventory_{flag}_not_verified")

    split_result = preflight.get("split_purge_result")
    if not isinstance(split_result, dict):
        _add(blockers, "split_purge_result_missing")
    else:
        if split_result.get("status") != "verified":
            _add(blockers, "split_purge_computed_not_verified")
        if split_result.get("training_authorized") is not True:
            _add(blockers, "split_purge_training_not_authorized")

    labels = preflight.get("settled_label_verification")
    label_audit = preflight.get("settled_label_verification_receipt_audit")
    if not isinstance(labels, dict):
        _add(blockers, "settled_label_verification_missing")
    else:
        if labels.get("status") != "verified" or labels.get("integrity_only") is not False:
            _add(blockers, "settled_label_computed_or_integrity_only")
        for flag in (
            "labels_verified",
            "maturity_verified",
            "opportunity_verified",
            "candidate_label_coverage_verified",
            "feature_table_authorized",
            "training_authorized",
        ):
            if labels.get(flag) is not True:
                _add(blockers, f"settled_label_{flag}_not_verified")
        bundles = labels.get("bundles")
        if not isinstance(bundles, list) or not bundles:
            _add(blockers, "settled_label_bundle_not_verified")
        else:
            for bundle in bundles:
                if not isinstance(bundle, dict):
                    _add(blockers, "settled_label_bundle_record_invalid")
                    continue
                crosswalk = bundle.get("crosswalk_result")
                if (not isinstance(crosswalk, dict)
                        or crosswalk.get("status") != "verified"
                        or crosswalk.get("training_allowed") is not True
                        or crosswalk.get("label_rows_and_proofs_validated") is not True):
                    _add(blockers, "candidate_label_crosswalk_not_trusted")
    if not isinstance(label_audit, dict) or label_audit.get("valid") is not True:
        _add(blockers, "settled_label_receipt_audit_invalid")

    acceptance = preflight.get("acceptance")
    if not isinstance(acceptance, dict):
        _add(blockers, "preflight_acceptance_invalid")
    else:
        for field in REQUIRED_ACCEPTANCE:
            if acceptance.get(field) is not True:
                _add(blockers, f"acceptance_{field}_not_verified")

    execution = preflight.get("execution")
    if not isinstance(execution, dict):
        _add(blockers, "preflight_execution_audit_invalid")
    elif any(execution.get(flag) is not False for flag in SIDE_EFFECT_FLAGS):
        _add(blockers, "preflight_side_effect_boundary_invalid")

    row_provenance = (
        execution.get("row_read_provenance")
        if isinstance(execution, dict) else None
    )
    row_receipt_audits = (
        execution.get("row_read_receipt_audits")
        if isinstance(execution, dict) else None
    )
    if not isinstance(row_receipt_audits, dict):
        row_receipt_audits = {}
    row_read_contract = gate_contract.get("row_read_provenance")
    allowed_reader_ids = (
        row_read_contract.get("allowed_reader_verifier_ids")
        if isinstance(row_read_contract, dict) else None
    )
    if not isinstance(allowed_reader_ids, dict):
        allowed_reader_ids = {}
    preflight_reads: dict[str, Any] = {}
    for flag, role in (
        ("label_rows_read", "label_rows"),
        ("proof_rows_read", "proof_rows"),
    ):
        value = (
            execution.get(flag)
            if isinstance(execution, dict) and type(execution.get(flag)) is bool
            else None
        )
        detail = row_provenance.get(role) if isinstance(row_provenance, dict) else None
        if value is None:
            _add(blockers, "preflight_data_read_audit_invalid")
            preflight_reads[flag] = {"read": None, "reader_scope_verified": False}
            continue
        if value is False:
            if detail is not None:
                _add(blockers, f"{flag}_provenance_present_without_row_read")
            preflight_reads[flag] = {
                "read": False,
                "reader_verifier_id": None,
                "reader_code_sha256": None,
                "reader_result_sha256": None,
                "reader_activation": None,
                "receipt_audit_valid": False,
                "reader_scope_verified": False,
            }
            continue
        if not isinstance(detail, dict):
            _add(blockers, f"{flag}_outside_trusted_verifier_scope")
            preflight_reads[flag] = {"read": True, "reader_scope_verified": False}
            continue
        reader_id = detail.get("reader_verifier_id")
        allowed_reader_id = allowed_reader_ids.get(role)
        reader_pin = next((
            item for item in pin_audit.values()
            if (isinstance(item, dict)
                and item.get("verifier_id") == reader_id
                and isinstance(allowed_reader_id, str)
                and reader_id == allowed_reader_id)
        ), None)
        reader_code_sha = detail.get("reader_code_sha256")
        reader_result_sha = detail.get("reader_result_sha256")
        receipt_audit = row_receipt_audits.get(reader_id)
        pin_valid = bool(
            isinstance(reader_pin, dict)
            and reader_pin.get("source_file_hash_matches") is True
            and reader_pin.get("activation_approved") is True
            and reader_pin.get("code_sha256") == reader_code_sha
        )
        receipt_valid = (
            isinstance(receipt_audit, dict)
            and receipt_audit.get("status") == "valid"
            and receipt_audit.get("result_status") == "verified"
            and receipt_audit.get("verifier_id") == reader_id
            and receipt_audit.get("verifier_code_sha256") == reader_code_sha
            and receipt_audit.get("result_sha256") == reader_result_sha
            and isinstance(reader_result_sha, str)
            and SHA256_RE.fullmatch(reader_result_sha) is not None
        )
        scope_verified = pin_valid and receipt_valid
        if not scope_verified:
            _add(blockers, f"{flag}_outside_trusted_verifier_scope")
        preflight_reads[flag] = {
            "read": True,
            "reader_verifier_id": reader_id,
            "reader_code_sha256": reader_code_sha,
            "reader_result_sha256": reader_result_sha,
            "reader_activation": (
                reader_pin.get("activation") if isinstance(reader_pin, dict) else None
            ),
            "allowed_reader_verifier_id": allowed_reader_id,
            "reader_code_pin_matches": pin_valid,
            "receipt_audit_status": (
                receipt_audit.get("status")
                if isinstance(receipt_audit, dict) else None
            ),
            "receipt_result_status": (
                receipt_audit.get("result_status")
                if isinstance(receipt_audit, dict) else None
            ),
            "receipt_audit_valid": receipt_valid,
            "reader_scope_verified": scope_verified,
        }

    return {
        "schema_version": 1,
        "gate_id": GATE_ID,
        "status": "blocked_diagnostic_only",
        "blockers": blockers,
        "preflight_data_reads": preflight_reads,
        "activation": "local_diagnostic_only",
        "training_authorization_capability": False,
        "training_authorized": False,
        "trainer_invocation_allowed": False,
        "scoring_authorized": False,
        "execution_disabled": True,
        "trust_boundary": {
            "computed_hashes_promoted_to_verified": False,
            "integrity_receipts_treated_as_source_authenticity": False,
            "label_or_proof_rows_read_by_gate": False,
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
    }


def _blocked(reason: str) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "gate_id": GATE_ID,
        "status": "blocked_diagnostic_only",
        "blockers": [reason],
        "activation": "local_diagnostic_only",
        "training_authorization_capability": False,
        "training_authorized": False,
        "trainer_invocation_allowed": False,
        "scoring_authorized": False,
        "execution_disabled": True,
        "trust_boundary": {
            "computed_hashes_promoted_to_verified": False,
            "integrity_receipts_treated_as_source_authenticity": False,
            "label_or_proof_rows_read_by_gate": False,
            "trainer_invoked": False,
            "model_deserialized": False,
            "scores_computed": False,
            "provider_requests_performed": False,
            "network_requests_performed": False,
            "writes_performed": False,
        },
    }
