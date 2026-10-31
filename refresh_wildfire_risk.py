"""Fetch/build forest Gold data, enforce quality gates, and train a model.

The default invocation is a no-write dry run. Pass ``--execute`` to contact
source APIs and write a new immutable Gold/model run under the project data
directory. Use ``--gold-run-id`` to train from an existing local Gold run
without making network requests.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import dotenv_values

from wildfire_risk_model import MODEL_ROOT, train, validate_gold_run


ROOT = Path(__file__).resolve().parent
REFRESH_ROOT = ROOT / "data" / "wildfire_refresh"
LOCK_PATH = REFRESH_ROOT / ".refresh.lock"
UTC = timezone.utc


def save_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    os.replace(temp, path)


def safe_id(value: str, field: str) -> str:
    if not value or any(ch not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
                        for ch in value):
        raise ValueError(f"invalid_{field}")
    return value


class RunLock:
    def __enter__(self):
        LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
        try:
            self.fd = os.open(LOCK_PATH, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        except FileExistsError as error:
            raise RuntimeError(f"refresh_already_running_lock={LOCK_PATH}") from error
        os.write(self.fd, f"pid={os.getpid()} started_utc={datetime.now(UTC).isoformat()}\n".encode())
        return self

    def __exit__(self, exc_type, exc, tb):
        os.close(self.fd)
        try:
            LOCK_PATH.unlink()
        except FileNotFoundError:
            pass


def run(args: argparse.Namespace) -> Path | None:
    refresh_id = args.run_id or f"refresh_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
    safe_id(refresh_id, "refresh_run_id")
    gold_run_id = safe_id(args.gold_run_id, "gold_run_id") if args.gold_run_id else None
    reuse_id = safe_id(args.reuse_source_run_id, "reuse_source_run_id") if args.reuse_source_run_id else None
    models = [part.strip().lower() for part in args.models.split(",") if part.strip()]
    if not models or any(model not in {"rf", "xgb"} for model in models):
        raise ValueError("models_must_be_rf_and_or_xgb")
    run_dir = REFRESH_ROOT / refresh_id
    if run_dir.exists():
        raise FileExistsError(f"refresh_run_already_exists_{refresh_id}")

    if not args.execute:
        key_configured = bool(dotenv_values(ROOT / ".env").get("FIRMS_MAP_KEY"))
        plan = {
            "status": "dry_run",
            "refresh_run_id": refresh_id,
            "project_root": str(ROOT),
            "output_root": str(ROOT / "data"),
            "actions": (["use existing immutable Gold run", "validate quality gates", "train and evaluate"]
                        if gold_run_id else [
                            "fetch FIRMS, WorldCover, ERA5 and terrain through wildfire_risk_gold.py",
                            "build a new retrospective Gold run for fixed issue dates 2022-01-01..2025-12-31",
                            "validate completeness, coverage, labels and feature quality",
                            "train/calibrate/select RF and XGBoost using chronological blocks",
                            "evaluate untouched 2025 test plus 20% spatial-block holdout",
                        ]),
            "source_key_present_in_dotenv": key_configured if not gold_run_id else None,
            "reuse_source_run_id": reuse_id,
            "gold_run_id": gold_run_id,
            "models": models,
            "n_jobs": args.n_jobs,
            "retrospective_only": True,
            "network_or_data_writes_performed": False,
            "execute_command": "python refresh_wildfire_risk.py --execute",
        }
        print(json.dumps(plan, ensure_ascii=False, indent=2))
        return None

    with RunLock():
        run_dir.mkdir(parents=True, exist_ok=False)
        state = {
            "refresh_run_id": refresh_id,
            "created_at_utc": datetime.now(UTC).isoformat(),
            "status": "running",
            "current_stage": "starting",
            "retrospective_only": True,
            "output_root": str(ROOT / "data"),
            "stages": [],
        }
        state_path = run_dir / "run.json"
        save_json(state_path, state)
        try:
            if not gold_run_id:
                source_env = dotenv_values(ROOT / ".env")
                if not source_env.get("FIRMS_MAP_KEY"):
                    raise RuntimeError("FIRMS_MAP_KEY_missing_from_dotenv; no source request made")
                gold_run_id = f"risk_2022_2025_{refresh_id.removeprefix('refresh_')}"
                gold_run_id = safe_id(gold_run_id, "generated_gold_run_id")
                command = [sys.executable, str(ROOT / "wildfire_risk_gold.py"),
                           "--run-id", gold_run_id]
                if reuse_id:
                    command.extend(["--reuse-source-run-id", reuse_id])
                state["current_stage"] = "fetch_and_build_gold"
                state["stages"].append({"name": "fetch_and_build_gold", "status": "running",
                                         "started_at_utc": datetime.now(UTC).isoformat(),
                                         "run_id": gold_run_id})
                save_json(state_path, state)
                print(f"[refresh] Building Gold run {gold_run_id}; outputs stay under {ROOT / 'data'}",
                      flush=True)
                completed = subprocess.run(command, cwd=ROOT, check=False)
                state["stages"][-1].update({"status": "complete" if completed.returncode == 0 else "failed",
                                            "finished_at_utc": datetime.now(UTC).isoformat(),
                                            "return_code": completed.returncode})
                if completed.returncode != 0:
                    raise RuntimeError(f"gold_builder_failed_return_code_{completed.returncode}")
            else:
                state["stages"].append({"name": "use_existing_gold", "status": "complete",
                                         "run_id": gold_run_id})

            state["current_stage"] = "quality_gate"
            save_json(state_path, state)
            run_path, manifest, quality, _ = validate_gold_run(gold_run_id)
            state["gold_run_id"] = gold_run_id
            state["stages"].append({"name": "quality_gate", "status": "complete",
                                    "quality_report": str((run_path / "quality_report.json").relative_to(ROOT)),
                                    "grid_day_rows": quality.get("actual_grid_day_rows"),
                                    "positive_rows": quality.get("positive_rows"),
                                    "operational_asof_eligible_rows": quality.get("operational_asof_eligible_rows"),
                                    "operational_asof_gate": quality.get("progress_assessment", {}).get(
                                        "operational_asof_gate", "unverified")})
            if args.operational:
                total = int(quality.get("actual_grid_day_rows", 0))
                if (quality.get("operational_asof_eligible_rows") != total
                        or quality.get("label_settlement_maturity_verified") is not True):
                    raise RuntimeError("operational_gate_failed_no_model_training_or_publication")
            else:
                state["warnings"] = [
                    "Retrospective mode only: current Gold uses ERA5 reanalysis and source availability vintages are not archived.",
                    "FIRMS no-detection labels are weak proxies; label settlement maturity is estimated, not provider-verified.",
                    "This run will not publish live forecasts or promote a production model.",
                ]
            state["current_stage"] = "train_and_evaluate"
            state["stages"].append({"name": "train_and_evaluate", "status": "running",
                                    "started_at_utc": datetime.now(UTC).isoformat(),
                                    "models": models})
            save_json(state_path, state)
            print(f"[refresh] Training from Gold run {gold_run_id}", flush=True)
            model_dir = train(gold_run_id, models=models, output_run_id=args.model_run_id,
                              seed=args.seed, n_jobs=args.n_jobs,
                              include_spatial_holdout=not args.skip_spatial_holdout)
            model_report = json.loads((model_dir / "report.json").read_text(encoding="utf-8"))
            state["stages"][-1].update({"status": "complete",
                                       "finished_at_utc": datetime.now(UTC).isoformat(),
                                       "model_run_id": model_dir.name,
                                       "selected_model": model_report["algorithm"]["selected_by_validation_brier"],
                                       "report": str((model_dir / "report.json").relative_to(ROOT))})
            state["model_run_id"] = model_dir.name
            state["status"] = "complete"
            state["current_stage"] = "complete"
            state["finished_at_utc"] = datetime.now(UTC).isoformat()
            save_json(state_path, state)
            print(json.dumps({"status": "complete", "refresh_run_id": refresh_id,
                              "gold_run_id": gold_run_id, "model_run_id": model_dir.name,
                              "retrospective_only": True, "run_manifest": str(state_path)},
                             ensure_ascii=False), flush=True)
            return run_dir
        except Exception as error:
            state["status"] = "failed"
            state["failed_at_utc"] = datetime.now(UTC).isoformat()
            state["error"] = f"{type(error).__name__}: {error}"
            save_json(state_path, state)
            raise


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true",
                        help="perform source requests and/or training; default is no-write dry run")
    parser.add_argument("--gold-run-id", help="train from an existing local Gold run (no fetch)")
    parser.add_argument("--reuse-source-run-id", help="reuse verified Bronze/Silver sources from an earlier run")
    parser.add_argument("--run-id", help="unique orchestration run id")
    parser.add_argument("--model-run-id", help="unique model output id")
    parser.add_argument("--models", default="rf,xgb", help="comma-separated rf,xgb candidates")
    parser.add_argument("--n-jobs", type=int, help="worker count, default up to 8 CPUs")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-spatial-holdout", action="store_true")
    parser.add_argument("--operational", action="store_true",
                        help="require point-in-time source and verified maturity gates; current Gold is expected to fail")
    args = parser.parse_args()
    try:
        run(args)
        return 0
    except Exception as error:
        print(f"FAIL wildfire-risk refresh: {type(error).__name__}: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
