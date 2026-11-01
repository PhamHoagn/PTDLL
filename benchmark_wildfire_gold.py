"""Read-only benchmark of the current forest Gold-to-model ingestion stage.

This measures the repository's real ``read_gold`` path (Parquet load, feature/
label/grid joins, validation, and input hashing). It writes no files, modifies
no Gold artifacts, and makes no network requests. It is a stage benchmark, not
an end-to-end forecast or Spark comparison.
"""
from __future__ import annotations

import argparse
import json
import re
import threading
import time
from pathlib import Path

import psutil

import wildfire_risk_model as model


RUN_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,120}$")


def benchmark(gold_run_id: str) -> dict:
    if not RUN_ID_RE.fullmatch(gold_run_id):
        raise ValueError("invalid_gold_run_id")
    run_root = (model.DATA_ROOT / gold_run_id).resolve()
    gold_root = (model.DATA_ROOT / gold_run_id / "gold").resolve()
    if not run_root.is_relative_to(model.DATA_ROOT.resolve()):
        raise ValueError("gold_run_path_outside_data_root")
    if not gold_root.is_relative_to(run_root):
        raise ValueError("gold_path_outside_run_root")
    parquet_paths = sorted(gold_root.rglob("*.parquet"))
    parquet_bytes = sum(path.stat().st_size for path in parquet_paths if path.is_file())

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

    sampler = threading.Thread(target=sample_memory, name="gold-memory-sampler", daemon=True)
    sampler.start()
    started = time.perf_counter()
    try:
        data, input_hashes, gold = model.read_gold(gold_run_id)
        elapsed = time.perf_counter() - started
        peak_rss[0] = max(peak_rss[0], process.memory_info().rss)
    finally:
        stop_sampling.set()
        sampler.join(timeout=1)

    row_count = len(data)
    if row_count <= 0 or elapsed <= 0:
        raise ValueError("benchmark_empty_or_invalid_result")
    return {
        "gold_run_id": gold_run_id,
        "stage": "read_gold: Parquet load, feature-label-grid joins, validation, and SHA-256 input hashing",
        "rows": row_count,
        "parquet_files": len(parquet_paths),
        "compressed_parquet_bytes": parquet_bytes,
        "elapsed_seconds": round(elapsed, 3),
        "grid_day_rows_per_second": round(row_count / elapsed, 1),
        "compressed_parquet_mib_per_second": round(parquet_bytes / 1_048_576 / elapsed, 2),
        "baseline_process_rss_bytes": baseline_rss,
        "peak_process_rss_bytes": peak_rss[0],
        "incremental_peak_process_rss_bytes": max(0, peak_rss[0] - baseline_rss),
        "physical_memory_bytes": psutil.virtual_memory().total,
        "input_hash_count": len(input_hashes),
        "gold_status": gold["manifest"].get("status"),
        "writes_artifacts": False,
        "network_requests": False,
        "scope_limit": "Does not measure model fitting, scoring, publishing, concurrent dashboard load, or compare Spark.",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-run-id", required=True, help="Existing immutable Gold run to read")
    args = parser.parse_args()
    result = benchmark(args.gold_run_id)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
