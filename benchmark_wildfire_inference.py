"""Read-only benchmark of retrospective held-out forest-model inference.

Loads the current Gold through the production reader, scores its chronological
test split with a hash-verified saved model, samples peak process RSS, and checks
the result against the saved test predictions. It writes no artifacts and makes
no network requests; it does not measure training or concurrent serving.
"""
from __future__ import annotations

import argparse
import json
import re
import threading
import time

import joblib
import numpy as np
import pandas as pd
import psutil

import wildfire_risk_model as model


RUN_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,120}$")


def benchmark(gold_run_id: str, model_run_id: str) -> dict:
    if not RUN_ID_RE.fullmatch(gold_run_id):
        raise ValueError("invalid_gold_run_id")
    model.safe_model_run_id(model_run_id)
    model_dir = (model.MODEL_ROOT / model_run_id).resolve()
    if not model_dir.is_relative_to(model.MODEL_ROOT.resolve()):
        raise ValueError("model_run_path_outside_model_root")
    report_path = model_dir / "report.json"
    report = json.loads(report_path.read_text(encoding="utf-8"))
    if report.get("status") != "complete" or report.get("gold_run_id") != gold_run_id:
        raise ValueError("model_report_gold_or_status_mismatch")
    model_path = model_dir / "model.joblib"
    if model.sha256_file(model_path) != report.get("model_sha256"):
        raise ValueError("model_artifact_hash_mismatch")

    process = psutil.Process()
    baseline_rss = process.memory_info().rss
    peak_rss = [baseline_rss]
    stop_sampling = threading.Event()

    def sample_memory() -> None:
        while not stop_sampling.is_set():
            try:
                peak_rss[0] = max(peak_rss[0], process.memory_info().rss)
            except psutil.Error:
                pass
            stop_sampling.wait(0.025)

    sampler = threading.Thread(target=sample_memory, name="inference-memory-sampler", daemon=True)
    sampler.start()
    try:
        read_started = time.perf_counter()
        data, _, _ = model.read_gold(gold_run_id)
        masks = model.split_masks(data)
        test = data.loc[masks["test"]].reset_index(drop=True)
        read_seconds = time.perf_counter() - read_started

        model_load_started = time.perf_counter()
        artifact = joblib.load(model_path)
        model_load_seconds = time.perf_counter() - model_load_started
        feature_columns = artifact.get("feature_columns")
        if not isinstance(feature_columns, list) or not feature_columns:
            raise ValueError("model_feature_columns_missing")
        missing = sorted(set(feature_columns) - set(test.columns))
        if missing:
            raise ValueError(f"gold_features_missing_{','.join(missing)}")
        matrix = test.loc[:, feature_columns].to_numpy(dtype=np.float32, copy=True)

        scoring_started = time.perf_counter()
        raw_probability = artifact["estimator"].predict_proba(matrix)[:, 1]
        probability = artifact["calibrator"].predict(raw_probability)
        scoring_seconds = time.perf_counter() - scoring_started
        if len(probability) != len(test) or not np.isfinite(probability).all():
            raise ValueError("inference_output_empty_or_nonfinite")
    finally:
        try:
            peak_rss[0] = max(peak_rss[0], process.memory_info().rss)
        except psutil.Error:
            pass
        stop_sampling.set()
        sampler.join(timeout=1)

    reference_path = model_dir / "predictions" / "heldout_test.parquet"
    reference = pd.read_parquet(reference_path, columns=[
        "grid_id", "issue_time_utc", "target", "probability",
    ])
    rescored = test.loc[:, ["grid_id", "issue_time_utc", "target"]].copy()
    rescored["recalculated_probability"] = probability
    comparison = reference.merge(
        rescored, on=["grid_id", "issue_time_utc", "target"],
        how="outer", validate="one_to_one", indicator=True,
    )
    matched = comparison["_merge"].eq("both")
    if not matched.all() or len(reference) != len(test):
        raise ValueError("saved_prediction_keys_do_not_match_test_split")
    max_abs_difference = float(np.max(np.abs(
        comparison.loc[matched, "probability"].to_numpy(dtype=float)
        - comparison.loc[matched, "recalculated_probability"].to_numpy(dtype=float)
    )))

    if read_seconds <= 0 or model_load_seconds < 0 or scoring_seconds <= 0:
        raise ValueError("benchmark_elapsed_time_invalid")
    return {
        "gold_run_id": gold_run_id,
        "model_run_id": model_run_id,
        "model_kind": artifact.get("model_kind"),
        "test_rows": int(len(test)),
        "feature_count": int(len(feature_columns)),
        "read_gold_seconds": round(read_seconds, 3),
        "model_load_seconds": round(model_load_seconds, 3),
        "scoring_seconds": round(scoring_seconds, 3),
        "scoring_rows_per_second": round(len(test) / scoring_seconds, 1),
        "baseline_process_rss_bytes": baseline_rss,
        "peak_process_rss_bytes": peak_rss[0],
        "incremental_peak_process_rss_bytes": max(0, peak_rss[0] - baseline_rss),
        "physical_memory_bytes": psutil.virtual_memory().total,
        "saved_prediction_rows_matched": int(matched.sum()),
        "max_absolute_difference_from_saved_predictions": max_abs_difference,
        "writes_artifacts": False,
        "network_requests": False,
        "scope_limit": "Does not measure training, publication, concurrent dashboard/model-server load, or a 16 GiB reference host.",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True, help="Verified existing Gold run")
    parser.add_argument("--model-run-id", required=True, help="Complete model run trained on that Gold")
    args = parser.parse_args()
    print(json.dumps(benchmark(args.gold_run_id, args.model_run_id), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
