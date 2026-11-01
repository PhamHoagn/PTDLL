"""Read-only parity audit for authentic retrospective wildfire Gold labels.

This checks that the saved Silver detections reproduce Gold grid-day counts and
weak-proxy labels. It does not create labels, call a provider, or validate
prospective availability, label maturity, or operational training readiness.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd


ROOT = Path(__file__).resolve().parent
DATA_ROOT = (ROOT / "data" / "wildfire_risk").resolve()
YEARS = tuple(range(2022, 2026))
RUN_ID_RE = re.compile(r"risk_[A-Za-z0-9_.-]{1,120}\Z")
SILVER_RELATIVE_PATH = Path("silver/firms_treecover_detections.parquet")
GRID_RELATIVE_PATH = Path("gold/grid_5000m.parquet")
LABEL_RELATIVE_PATH = Path("gold/grid_daily_labels")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _inside(root: Path, path: Path, code: str) -> Path:
    resolved_root = root.resolve()
    resolved_path = path.resolve()
    if not resolved_path.is_relative_to(resolved_root) or resolved_path == resolved_root:
        raise ValueError(code)
    return resolved_path


def _read_json(path: Path, code: str) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(code) from error
    if not isinstance(value, dict):
        raise ValueError(code)
    return value


def _verify_output(run_dir: Path, manifest: dict[str, Any], relative: Path) -> dict[str, Any]:
    output = _inside(run_dir, run_dir / relative, "gold_output_path_invalid")
    if not output.is_file():
        raise FileNotFoundError("gold_output_missing")
    root_relative = output.relative_to(ROOT.resolve()).as_posix()
    root_relative_key = root_relative.casefold()
    inventory = manifest.get("outputs")
    if not isinstance(inventory, list):
        raise ValueError("gold_output_inventory_missing")
    matches = [item for item in inventory if isinstance(item, dict)
               and isinstance(item.get("name"), str)
               and item["name"].replace("\\", "/").casefold() == root_relative_key]
    if len(matches) != 1:
        raise ValueError("gold_output_inventory_reference_invalid")
    entry = matches[0]
    actual_digest = _sha256(output)
    if entry.get("sha256") != actual_digest:
        raise ValueError("gold_output_hash_mismatch")
    if entry.get("bytes") != output.stat().st_size:
        raise ValueError("gold_output_size_mismatch")
    return {"path": root_relative, "sha256": actual_digest,
            "bytes": output.stat().st_size}


def _utc_day(series: pd.Series, field: str) -> pd.Series:
    values = pd.to_datetime(series, utc=True, errors="coerce")
    if values.isna().any():
        raise ValueError(f"{field}_timestamp_invalid")
    floored = values.dt.floor("D")
    if not values.eq(floored).all():
        raise ValueError(f"{field}_not_utc_midnight")
    return floored


def audit(gold_run_id: str) -> dict[str, Any]:
    if not isinstance(gold_run_id, str) or not RUN_ID_RE.fullmatch(gold_run_id):
        raise ValueError("gold_run_id_invalid")
    if not DATA_ROOT.is_relative_to(ROOT.resolve()) or DATA_ROOT == ROOT.resolve():
        raise ValueError("wildfire_data_root_outside_repository")
    run_dir = _inside(DATA_ROOT, DATA_ROOT / gold_run_id, "gold_run_path_invalid")
    manifest_path = _inside(run_dir, run_dir / "manifest.json", "gold_manifest_path_invalid")
    manifest = _read_json(manifest_path, "gold_manifest_invalid")
    if manifest.get("run_id") != gold_run_id or manifest.get("status") != "complete":
        raise ValueError("gold_run_not_complete")

    silver_file = _verify_output(run_dir, manifest, SILVER_RELATIVE_PATH)
    grid_file = _verify_output(run_dir, manifest, GRID_RELATIVE_PATH)
    grid = pd.read_parquet(run_dir / GRID_RELATIVE_PATH,
                           columns=["grid_id", "forest_fraction"])
    if grid.grid_id.isna().any() or grid.grid_id.astype(str).duplicated().any():
        raise ValueError("gold_grid_keys_invalid")
    forest_threshold = manifest.get("grid", {}).get("forest_threshold")
    if isinstance(forest_threshold, bool):
        raise ValueError("gold_forest_threshold_invalid")
    try:
        forest_threshold = float(forest_threshold)
    except (TypeError, ValueError) as error:
        raise ValueError("gold_forest_threshold_invalid") from error
    if not math.isfinite(forest_threshold) or not 0 <= forest_threshold <= 1:
        raise ValueError("gold_forest_threshold_invalid")
    forest_fraction = pd.to_numeric(grid.forest_fraction, errors="coerce")
    finite_fractions = forest_fraction.dropna()
    if (not finite_fractions.map(math.isfinite).all()
            or not finite_fractions.between(0, 1).all()):
        raise ValueError("gold_grid_forest_fraction_invalid")
    eligible_ids = set(grid.loc[
        forest_fraction.notna() & forest_fraction.ge(forest_threshold), "grid_id"
    ].astype(str))
    expected_eligible = manifest.get("grid", {}).get("forest_eligible_cells")
    if expected_eligible != len(eligible_ids):
        raise ValueError("gold_forest_eligible_count_mismatch")

    silver = pd.read_parquet(run_dir / SILVER_RELATIVE_PATH,
                             columns=["grid_id", "issue_date"])
    if silver.grid_id.isna().any():
        raise ValueError("silver_detection_grid_id_missing")
    silver["grid_id"] = silver.grid_id.astype(str)
    silver["issue_date"] = _utc_day(silver.issue_date, "silver_issue_date")
    grid_ids = set(grid.grid_id.astype(str))
    if not set(silver.grid_id).issubset(grid_ids):
        raise ValueError("silver_detection_grid_id_not_in_gold_grid")

    target_silver = silver.loc[silver.issue_date.dt.year.isin(YEARS)].copy()
    context_rows = int(len(silver) - len(target_silver))
    silver_year_groups = {
        year: group.groupby(["grid_id", "issue_date"], sort=False).size()
        for year, group in target_silver.groupby(target_silver.issue_date.dt.year)
    }
    empty_event_index = pd.MultiIndex.from_arrays(
        [[], []], names=["grid_id", "issue_date"]
    )

    yearly: list[dict[str, Any]] = []
    failures: list[str] = []
    for year in YEARS:
        labels_relative = LABEL_RELATIVE_PATH / f"issue_year={year}" / "part-0.parquet"
        labels_file = _verify_output(run_dir, manifest, labels_relative)
        labels = pd.read_parquet(
            run_dir / labels_relative,
            columns=["grid_id", "issue_time_utc", "target_start_utc", "target_end_utc",
                     "label_detection_any", "label_status", "target_source_api_coverage_status",
                     "n_forest_detections"],
        )
        if labels.grid_id.isna().any():
            raise ValueError(f"gold_label_grid_id_missing_{year}")
        labels["grid_id"] = labels.grid_id.astype(str)
        labels["issue_time_utc"] = _utc_day(labels.issue_time_utc, f"gold_issue_time_{year}")
        labels["target_start_utc"] = _utc_day(labels.target_start_utc, f"gold_target_start_{year}")
        target_end = pd.to_datetime(labels.target_end_utc, utc=True, errors="coerce")
        if target_end.isna().any() or not target_end.eq(
            labels.issue_time_utc + pd.Timedelta(1, unit="D")
        ).all():
            raise ValueError(f"gold_target_window_invalid_{year}")
        if not labels.issue_time_utc.dt.year.eq(year).all():
            raise ValueError(f"gold_partition_year_mismatch_{year}")
        if not labels.target_start_utc.eq(labels.issue_time_utc).all():
            raise ValueError(f"gold_target_start_mismatch_{year}")
        if labels.duplicated(["grid_id", "issue_time_utc"]).any():
            raise ValueError(f"gold_label_duplicate_key_{year}")
        if not set(labels.grid_id).issubset(eligible_ids):
            raise ValueError(f"gold_label_ineligible_grid_id_{year}")

        year_dates = pd.date_range(
            start=f"{year}-01-01", end=f"{year + 1}-01-01",
            freq="D", inclusive="left", tz="UTC",
        )
        full_grid_day_count = len(eligible_ids) * len(year_dates)
        grid_rows_per_cell = labels.groupby("grid_id", sort=False).issue_time_utc.nunique()
        grid_rows_per_day = labels.groupby("issue_time_utc", sort=False).grid_id.nunique()
        if (len(labels) != full_grid_day_count
                or labels.grid_id.nunique() != len(eligible_ids)
                or labels.issue_time_utc.nunique() != len(year_dates)
                or not grid_rows_per_cell.eq(len(year_dates)).all()
                or not grid_rows_per_day.eq(len(eligible_ids)).all()):
            failures.append(f"gold_grid_day_keyspace_incomplete_{year}")

        coverage_status = labels.target_source_api_coverage_status.astype("string")
        allowed_coverage = {"api_complete", "missing_source_day"}
        if not coverage_status.isin(allowed_coverage).all():
            failures.append(f"gold_coverage_status_invalid_{year}")
        known = coverage_status.eq("api_complete")
        label_status = labels.label_status.astype("string")
        counts = pd.to_numeric(labels.n_forest_detections, errors="coerce")
        targets = pd.to_numeric(labels.label_detection_any, errors="coerce")
        if counts.loc[known].isna().any() or targets.loc[known].isna().any():
            failures.append(f"known_label_values_missing_{year}")
        if not targets.loc[known].isin([0, 1]).all():
            failures.append(f"known_label_values_out_of_range_{year}")
        if (targets.loc[~known].notna().any() or counts.loc[~known].notna().any()):
            failures.append(f"unknown_label_rows_not_null_{year}")
        expected_label_status = pd.Series("unknown_source_incomplete", index=labels.index,
                                          dtype="string")
        expected_label_status.loc[known & targets.eq(1)] = "detected_on_treecover"
        expected_label_status.loc[known & targets.eq(0)] = (
            "api_complete_no_detection_weak_proxy"
        )
        if label_status.isna().any() or not label_status.eq(expected_label_status).all():
            failures.append(f"gold_label_status_inconsistent_{year}")

        year_events = silver_year_groups.get(
            year, pd.Series(dtype="int64", index=empty_event_index)
        )
        eligible_events = year_events.loc[
            year_events.index.get_level_values("grid_id").isin(eligible_ids)
        ]
        keys = pd.MultiIndex.from_frame(labels[["grid_id", "issue_time_utc"]],
                                        names=["grid_id", "issue_date"])
        expected_counts = eligible_events.reindex(keys, fill_value=0).to_numpy(dtype="int64")
        recorded_counts = counts.to_numpy(dtype="float64", na_value=float("nan"))
        target_values = targets.to_numpy(dtype="float64", na_value=float("nan"))
        known_array = known.to_numpy(dtype=bool)
        count_mismatches = known_array & (recorded_counts != expected_counts)
        label_mismatches = known_array & (target_values != (expected_counts > 0).astype("float64"))
        gold_keys = pd.MultiIndex.from_frame(labels[["grid_id", "issue_time_utc"]],
                                             names=["grid_id", "issue_date"])
        orphan_groups = eligible_events.index.difference(gold_keys)
        if len(orphan_groups):
            failures.append(f"eligible_silver_groups_missing_gold_row_{year}")
        if count_mismatches.any():
            failures.append(f"silver_gold_detection_count_mismatch_{year}")
        if label_mismatches.any():
            failures.append(f"silver_gold_any_label_mismatch_{year}")

        ineligible_events = year_events.loc[
            ~year_events.index.get_level_values("grid_id").isin(eligible_ids)
        ]
        positive = known & targets.eq(1)
        weak_negative = known & targets.eq(0)
        yearly.append({
            "year": year,
            "label_artifact": labels_file,
            "gold_rows": int(len(labels)),
            "covered_rows": int(known.sum()),
            "positive_rows": int(positive.sum()),
            "weak_negative_rows": int(weak_negative.sum()),
            "unknown_rows": int((~known).sum()),
            "silver_detection_rows": int(len(target_silver.loc[target_silver.issue_date.dt.year.eq(year)])),
            "eligible_silver_grid_day_groups": int(len(eligible_events)),
            "ineligible_cell_silver_detection_rows": int(
                len(target_silver.loc[target_silver.issue_date.dt.year.eq(year)
                                      & ~target_silver.grid_id.isin(eligible_ids)])
            ),
            "eligible_silver_groups_without_gold_row": int(len(orphan_groups)),
            "detection_count_mismatch_rows": int(count_mismatches.sum()),
            "any_label_mismatch_rows": int(label_mismatches.sum()),
        })

    quality_value = manifest.get("quality", {})
    quality = quality_value if isinstance(quality_value, dict) else {}
    status = "pass" if not failures else "fail"
    return {
        "schema_version": 2,
        "audit_id": f"gold_label_parity_{gold_run_id}",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "status": status,
        "gold_run_id": gold_run_id,
        "gold_manifest_sha256": _sha256(manifest_path),
        "input_artifacts": [silver_file, grid_file],
        "forest_threshold": forest_threshold,
        "forest_eligible_cells": len(eligible_ids),
        "target_years": list(YEARS),
        "silver_rows_outside_target_years": context_rows,
        "yearly": yearly,
        "invariants": {
            "failures": failures,
            "detection_count_mismatch_rows": sum(row["detection_count_mismatch_rows"] for row in yearly),
            "any_label_mismatch_rows": sum(row["any_label_mismatch_rows"] for row in yearly),
            "eligible_silver_groups_without_gold_row": sum(
                row["eligible_silver_groups_without_gold_row"] for row in yearly
            ),
        },
        "operational_scope": {
            "prospective_labels_created": False,
            "provider_requests_performed": False,
            "trainer_invoked": False,
            "operational_asof_eligible_rows": quality.get("operational_asof_eligible_rows"),
            "label_maturity_verified": False,
            "training_ready": False,
            "limitation": (
                "This verifies retrospective Silver-to-Gold aggregation only; it does not establish "
                "prospective source availability, satellite observability, label maturity, or "
                "trainer compatibility."
            ),
        },
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True)
    parser.add_argument("--output", help="optional new JSON report path inside the repository")
    args = parser.parse_args(argv)
    try:
        report = audit(args.gold_run_id)
        if args.output:
            output = _inside(ROOT, ROOT / args.output, "audit_output_path_invalid")
            output.parent.mkdir(parents=True, exist_ok=True)
            report["report_path"] = output.relative_to(ROOT.resolve()).as_posix()
            body = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
            with output.open("x", encoding="utf-8", newline="\n") as stream:
                stream.write(body)
                stream.flush()
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
        return 0 if report["status"] == "pass" else 2
    except Exception as error:
        print(json.dumps({"status": "error", "error": f"{type(error).__name__}:{str(error)[:160]}",
                          "provider_requests_performed": False, "trainer_invoked": False},
                         ensure_ascii=False, indent=2), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
