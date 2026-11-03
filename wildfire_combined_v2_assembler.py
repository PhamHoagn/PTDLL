"""Hash-bound in-memory assembly for prospective combined-v2 features.

The assembler never writes candidates, labels, scores, or operational records.
It joins the bounded local source scan to the pure feature transformer only
after a separately trusted availability verifier approves the pinned sources.
"""
from __future__ import annotations

from collections.abc import Callable
from copy import deepcopy
from typing import Any

import pandas as pd

import wildfire_combined_v2_features as feature_builder
import wildfire_combined_v2_sources as source_verifier
import wildfire_prospective_contracts as contracts


REQUIRED_FRAME_COLUMNS = {
    "gold_grid": source_verifier.GOLD_GRID_COLUMNS,
    "forecast_weather_hourly": source_verifier.FORECAST_COLUMNS,
    "observed_weather_hourly": source_verifier.HISTORICAL_WEATHER_COLUMNS,
    "fire_history_detections": source_verifier.FIRE_HISTORY_COLUMNS,
}
SOURCE_EVIDENCE_PIN_FIELDS = {
    "gold": ("source_id", "manifest_sha256", "artifact_sha256"),
    "forecast": ("source_id", "manifest_sha256", "artifact_sha256"),
    "historical_weather": ("source_id", "manifest_sha256", "artifact_sha256"),
    "fire_history": ("source_id", "manifest_sha256", "artifact_sha256"),
}
FRAME_COMPONENTS = {
    "gold_grid": "gold",
    "forecast_weather_hourly": "forecast",
    "observed_weather_hourly": "historical_weather",
    "fire_history_detections": "fire_history",
}


def _source_pins(components: dict[str, dict[str, Any]]) -> dict[str, str]:
    forecast = components["forecast"]
    history = components["historical_weather"]
    fire = components["fire_history"]
    gold = components["gold"]
    fields = {
        "source_vintage_id": forecast.get("source_id"),
        "source_manifest_sha256": forecast.get("manifest_sha256"),
        "forecast_artifact_sha256": forecast.get("artifact_sha256"),
        "historical_weather_vintage_id": history.get("source_id"),
        "historical_weather_manifest_sha256": history.get("manifest_sha256"),
        "historical_weather_artifact_sha256": history.get("artifact_sha256"),
        "fire_history_vintage_id": fire.get("source_id"),
        "fire_history_manifest_sha256": fire.get("manifest_sha256"),
        "fire_history_artifact_sha256": fire.get("artifact_sha256"),
        "gold_run_id": gold.get("source_id"),
        "gold_manifest_sha256": gold.get("manifest_sha256"),
        "gold_grid_sha256": gold.get("artifact_sha256"),
    }
    if any(not isinstance(value, str) or not value for value in fields.values()):
        raise ValueError("combined_v2_source_pins_incomplete")
    return fields  # type: ignore[return-value]


def _structural_blockers(plan: dict[str, Any]) -> list[str]:
    components = plan.get("components")
    if not isinstance(components, dict):
        return ["source_plan_components_missing"]
    blockers: list[str] = []
    for name in ("gold", "forecast", "historical_weather", "fire_history"):
        state = components.get(name)
        if not isinstance(state, dict):
            blockers.append(f"{name}:source_state_missing")
            continue
        if state.get("presence") != "present":
            blockers.append(f"{name}:source_not_present")
        if state.get("integrity") != "verified":
            blockers.append(f"{name}:integrity_not_verified")
        if state.get("asof") == "ineligible":
            blockers.append(f"{name}:source_asof_ineligible")
        scan = state.get("row_scan")
        if name != "gold" and (
            not isinstance(scan, dict) or scan.get("status") != "verified"
        ):
            blockers.append(f"{name}:row_scan_not_verified")
        if name == "gold" and state.get("coverage") != "complete":
            blockers.append("gold:forest_mask_coverage_not_complete")
        if name in {"forecast", "historical_weather"}:
            if state.get("coverage") not in {"complete", "incomplete"}:
                blockers.append(f"{name}:coverage_not_evaluated")
            if isinstance(scan, dict) and scan.get("availability_after_issue_time"):
                blockers.append(f"{name}:row_available_after_issue")
        elif name == "fire_history" and isinstance(scan, dict):
            if scan.get("availability_after_issue_time"):
                blockers.append("fire_history:row_available_after_issue")
        if name == "gold" and state.get("asof") == "ineligible":
            blockers.append("gold:static_source_after_issue")
        if name == "forecast" and state.get("gold_lineage_match") != "matched":
            blockers.append("forecast:gold_lineage_not_matched")
    return sorted(set(blockers))


def _check_evidence_pins(
    components: dict[str, dict[str, Any]],
    evidence: dict[str, dict[str, Any]],
) -> list[str]:
    if set(evidence) != set(SOURCE_EVIDENCE_PIN_FIELDS):
        return ["trusted_source_evidence_components_invalid"]
    blockers: list[str] = []
    for name, fields in SOURCE_EVIDENCE_PIN_FIELDS.items():
        state = components[name]
        item = evidence.get(name)
        if not isinstance(item, dict):
            blockers.append(f"{name}:trusted_evidence_missing")
            continue
        for field in fields:
            if item.get(field) != state.get(field):
                blockers.append(f"{name}:trusted_evidence_pin_mismatch")
                break
    return sorted(set(blockers))


def _same_utc_claim(left: Any, right: Any) -> bool:
    if left is None or right is None:
        return left is right
    try:
        left_time = pd.Timestamp(left)
        right_time = pd.Timestamp(right)
    except (TypeError, ValueError, OverflowError):
        return False
    if left_time.tzinfo is None or right_time.tzinfo is None:
        return False
    return left_time.tz_convert("UTC") == right_time.tz_convert("UTC")


def _check_manifest_evidence_bindings(
    plan: dict[str, Any],
    proof_context: dict[str, dict[str, Any]],
    evidence: dict[str, dict[str, Any]],
) -> list[str]:
    """Reject trusted claims that contradict the original pinned manifests.

    This binds returned claims to declared inputs; it does not authenticate
    provider or clock evidence. That remains the callback's responsibility.
    """
    components = plan.get("components")
    if not isinstance(components, dict):
        return ["trusted_evidence_source_components_missing"]
    if set(proof_context) != set(FRAME_COMPONENTS.values()):
        return ["trusted_evidence_proof_context_components_invalid"]
    blockers: list[str] = []
    issue_time = plan.get("issue_time_utc")

    for name in FRAME_COMPONENTS.values():
        state = components.get(name)
        context = proof_context.get(name)
        item = evidence.get(name)
        if not isinstance(state, dict) or not isinstance(context, dict):
            blockers.append(f"{name}:trusted_evidence_binding_context_missing")
            continue
        if not isinstance(item, dict):
            blockers.append(f"{name}:trusted_evidence_missing")
            continue
        manifest = context.get("manifest")
        if not isinstance(manifest, dict):
            blockers.append(f"{name}:trusted_evidence_manifest_missing")
            continue
        for field in ("manifest_sha256", "artifact_sha256", "artifact_bytes"):
            if context.get(field) != state.get(field):
                blockers.append(f"{name}:proof_context_{field}_mismatch")
                break

        identity_field = {
            "gold": "run_id",
            "forecast": "archive_id",
            "historical_weather": "bundle_id",
            "fire_history": "bundle_id",
        }[name]
        if manifest.get(identity_field) != state.get("source_id"):
            blockers.append(f"{name}:manifest_identity_mismatch")

        if name in {"gold", "forecast", "historical_weather"}:
            if item.get("coverage") != state.get("coverage"):
                blockers.append(f"{name}:trusted_evidence_coverage_mismatch")

        if name in {"historical_weather", "fire_history"}:
            availability = manifest.get("availability")
            coverage = manifest.get("coverage")
            if not isinstance(availability, dict) or not isinstance(coverage, dict):
                blockers.append(f"{name}:manifest_evidence_sections_missing")
                continue
            for evidence_field, manifest_field in (
                ("availability_method", "availability_method"),
                ("source_available_at_utc", "source_available_at_utc"),
                ("retrieved_at_utc", "retrieved_at_utc"),
                ("available_at_utc", "available_at_utc"),
                ("attestation_sha256", "attestation_sha256"),
            ):
                if (evidence_field not in item
                        and evidence_field in {
                            "source_available_at_utc", "retrieved_at_utc",
                        }):
                    continue
                expected = availability.get(manifest_field)
                actual = item.get(evidence_field)
                matches = (
                    _same_utc_claim(actual, expected)
                    if evidence_field.endswith("_at_utc")
                    else actual == expected
                )
                if not matches:
                    blockers.append(
                        f"{name}:trusted_evidence_{evidence_field}_mismatch"
                    )
            for field in ("coverage_start_utc", "coverage_end_exclusive_utc"):
                if not _same_utc_claim(item.get(field), coverage.get(field)):
                    blockers.append(f"{name}:trusted_evidence_{field}_mismatch")
            if name == "fire_history":
                declared_complete = coverage.get(
                    "snapshot_complete_for_region_and_window"
                )
                if (type(declared_complete) is not bool
                        or item.get("snapshot_complete_for_region_and_window")
                        is not declared_complete
                        or item.get("coverage") != coverage.get("status")):
                    blockers.append(
                        "fire_history:trusted_evidence_completeness_mismatch"
                    )

        elif name == "forecast":
            weather = manifest.get("weather")
            if not isinstance(weather, dict):
                blockers.append("forecast:manifest_weather_evidence_missing")
                continue
            if not _same_utc_claim(item.get("issue_time_utc"), issue_time):
                blockers.append("forecast:trusted_evidence_issue_time_mismatch")
            if "availability_method" in weather and item.get(
                "availability_method"
            ) != weather.get("availability_method"):
                blockers.append(
                    "forecast:trusted_evidence_availability_method_mismatch"
                )
            received_at = weather.get("response_received_at_utc")
            if received_at is not None and not _same_utc_claim(
                item.get("retrieved_at_utc"), received_at,
            ):
                if "retrieved_at_utc" in item:
                    blockers.append(
                        "forecast:trusted_evidence_retrieved_at_mismatch"
                    )
            expected_available_at = weather.get("available_at_utc")
            if expected_available_at is None:
                method = weather.get("availability_method")
                if method == "contemporaneous_capture_with_attested_utc_clock":
                    expected_available_at = received_at
                elif method == "verified_provider_publication":
                    expected_available_at = weather.get("source_available_at_utc")
            if expected_available_at is not None and not _same_utc_claim(
                item.get("available_at_utc"), expected_available_at,
            ):
                blockers.append("forecast:trusted_evidence_available_at_mismatch")
            for evidence_field, manifest_field in (
                ("source_available_at_utc", "source_available_at_utc"),
                ("available_at_utc", "available_at_utc"),
                ("attestation_sha256", "availability_attestation_sha256"),
            ):
                if manifest_field in weather:
                    expected = weather.get(manifest_field)
                    actual = item.get(evidence_field)
                    matches = (
                        _same_utc_claim(actual, expected)
                        if evidence_field.endswith("_at_utc")
                        else actual == expected
                    )
                    if not matches:
                        blockers.append(
                            f"forecast:trusted_evidence_{evidence_field}_mismatch"
                        )

        else:  # gold static-layer release evidence
            known_release_bound = state.get("worldcover_release_upper_bound_utc")
            trusted_release_bound = item.get("static_layer_release_upper_bound_utc")
            if (known_release_bound is not None
                    and trusted_release_bound is not None):
                try:
                    trusted_time = pd.Timestamp(trusted_release_bound)
                    known_time = pd.Timestamp(known_release_bound)
                    release_bound_valid = (
                        trusted_time.tzinfo is not None
                        and known_time.tzinfo is not None
                        and trusted_time.tz_convert("UTC")
                        >= known_time.tz_convert("UTC")
                    )
                except (TypeError, ValueError, OverflowError):
                    release_bound_valid = False
                if not release_bound_valid:
                    blockers.append("gold:trusted_static_release_bound_mismatch")

    return sorted(set(blockers))


def _blocked_summary(
    plan: dict[str, Any],
    blockers: list[str],
    *,
    feature_transform_invoked: bool = False,
    frames_collected: bool = False,
    frames_discarded: bool = False,
) -> dict[str, Any]:
    execution = plan.get("execution")
    execution = execution if isinstance(execution, dict) else {}
    return {
        "schema_version": 1,
        "command": "combined-v2-build-memory",
        "status": "blocked",
        "contract_id": contracts.COMBINED_FEATURE_CONTRACT_ID,
        "contract_sha256": contracts.COMBINED_FEATURE_CONTRACT_SHA256,
        "issue_time_utc": plan.get("issue_time_utc"),
        "blockers": sorted(set(blockers)),
        "feature_transform_invoked": feature_transform_invoked,
        "feature_rows_built": False,
        "feature_frames_collected": frames_collected,
        "collected_frames_discarded": frames_discarded,
        "training_ready": False,
        "labels_attached": False,
        "writes_performed": False,
        "execution": {
            "network_requests_performed": False,
            "provider_requests_performed": False,
            "parquet_data_rows_read": bool(
                execution.get("parquet_data_rows_read", False)
            ),
            "parquet_rows_scanned": execution.get("parquet_rows_scanned", 0),
            "operational_writes_performed": False,
        },
    }


def build_features_from_local_bundles(
    *,
    issue_time_utc: str,
    gold_run_id: str,
    forecast_vintage_id: str,
    historical_weather_bundle_id: str,
    fire_history_bundle_id: str,
    trusted_source_evidence_verifier: Callable[
        [dict[str, Any], dict[str, dict[str, Any]]], dict[str, dict[str, Any]]
    ] | None = None,
) -> tuple[pd.DataFrame | None, dict[str, Any]]:
    """Build one combined-v2 feature frame in memory, or fail closed.

    ``trusted_source_evidence_verifier`` must be supplied by the application
    layer that independently verifies provider publication or attested UTC
    clock evidence and full-region fire-history coverage. A manifest, a local
    hash, or this assembler alone cannot establish those facts. The verifier
    receives the row-scan plan and pinned manifest context, then returns the
    source-evidence mapping consumed by the feature transformer.
    """
    if not callable(trusted_source_evidence_verifier):
        plan = source_verifier.create_source_verification_plan(
            issue_time_utc=issue_time_utc,
            gold_run_id=gold_run_id,
            forecast_vintage_id=forecast_vintage_id,
            historical_weather_bundle_id=historical_weather_bundle_id,
            fire_history_bundle_id=fire_history_bundle_id,
        )
        summary = _blocked_summary(
            plan, [*plan.get("blockers", []),
                   "trusted_source_evidence_verifier_not_configured"],
        )
        return None, summary

    plan, collected, proof_context = source_verifier.verify_and_collect_feature_inputs(
        issue_time_utc=issue_time_utc,
        gold_run_id=gold_run_id,
        forecast_vintage_id=forecast_vintage_id,
        historical_weather_bundle_id=historical_weather_bundle_id,
        fire_history_bundle_id=fire_history_bundle_id,
    )
    blockers = _structural_blockers(plan)
    if blockers:
        return None, _blocked_summary(
            plan, blockers, frames_collected=bool(collected),
            frames_discarded=bool(collected),
        )

    try:
        # Treat the callback as an evidence reader. It must not be able to
        # rewrite the source plan or proof context that are used below to bind
        # its result back to the originally verified manifests.
        source_evidence = trusted_source_evidence_verifier(
            deepcopy(plan), deepcopy(proof_context),
        )
    except Exception as error:
        return None, _blocked_summary(
            plan,
            [f"trusted_source_evidence_verification_failed:{type(error).__name__}"],
            frames_collected=True,
            frames_discarded=True,
        )
    if not isinstance(source_evidence, dict):
        return None, _blocked_summary(
            plan, ["trusted_source_evidence_result_invalid"],
            frames_collected=True,
            frames_discarded=True,
        )

    components = plan["components"]
    pin_blockers = _check_evidence_pins(components, source_evidence)
    pin_blockers.extend(_check_manifest_evidence_bindings(
        plan, proof_context, source_evidence,
    ))
    if pin_blockers:
        return None, _blocked_summary(
            plan, pin_blockers, frames_collected=True, frames_discarded=True,
        )

    frame_blockers = []
    frames: dict[str, pd.DataFrame] = {}
    for name, required_columns in REQUIRED_FRAME_COLUMNS.items():
        values = collected.get(name)
        if not isinstance(values, dict):
            frame_blockers.append(f"{name}:verified_rows_missing")
            continue
        if not required_columns.issubset(values):
            frame_blockers.append(f"{name}:verified_columns_missing")
            continue
        row_lengths = {len(values[column]) for column in required_columns}
        if len(row_lengths) != 1:
            frame_blockers.append(f"{name}:verified_row_count_mismatch")
            continue
        frame = pd.DataFrame(values)
        expected_rows = components[FRAME_COMPONENTS[name]].get("parquet_rows")
        if expected_rows is not None and len(frame) != expected_rows:
            frame_blockers.append(f"{name}:verified_row_count_mismatch")
        frames[name] = frame
    if frame_blockers:
        return None, _blocked_summary(
            plan, frame_blockers, frames_collected=True, frames_discarded=True,
        )

    try:
        pins = _source_pins(components)
        feature_frame, feature_summary = feature_builder.build_features_from_verified_sources(
            issue_time_utc=issue_time_utc,
            gold_grid=frames["gold_grid"],
            observed_weather_hourly=frames["observed_weather_hourly"],
            forecast_weather_hourly=frames["forecast_weather_hourly"],
            fire_history_detections=frames["fire_history_detections"],
            source_pins=pins,
            source_evidence=source_evidence,
            forest_threshold=float(components["gold"]["forest_threshold"]),
            expected_eligible_cells=components["gold"]["eligible_grid_count"],
        )
    except (KeyError, TypeError, ValueError, OverflowError) as error:
        return None, _blocked_summary(
            plan, [f"combined_v2_feature_transform_blocked:{str(error)[:96]}"],
            feature_transform_invoked=True,
            frames_collected=True,
            frames_discarded=True,
        )

    summary = {
        **feature_summary,
        "command": "combined-v2-build-memory",
        "status": "feature_table_built_in_memory",
        "feature_transform_invoked": True,
        "feature_rows_built": True,
        "feature_frames_collected": True,
        "collected_frames_discarded": False,
        "training_ready": False,
        "labels_attached": False,
        "writes_performed": False,
        "execution": {
            "network_requests_performed": False,
            "provider_requests_performed": False,
            "parquet_data_rows_read": True,
            "parquet_rows_scanned": plan["execution"]["parquet_rows_scanned"],
            "operational_writes_performed": False,
        },
    }
    return feature_frame, summary
