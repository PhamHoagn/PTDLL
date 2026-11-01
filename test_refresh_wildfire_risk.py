from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

import refresh_wildfire_risk as refresh


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _write_gold(root: Path, gold_id: str = "gold_test", *, status: str = "complete"):
    run_path = root / "data" / "wildfire_risk" / gold_id
    run_path.mkdir(parents=True)
    rows = len(refresh.PARTITION_YEARS)
    source_groups = {
        "weather": ("Open-Meteo archived forecast", "Open-Meteo"),
        "forest": ("ESA WorldCover", "ESA"),
        "terrain": ("Copernicus DEM GLO-90", "Copernicus"),
        "fire_history": ("NASA FIRMS VIIRS NOAA-20 SP", "NASA FIRMS"),
        "label": ("NASA FIRMS VIIRS NOAA-20 SP", "NASA FIRMS"),
    }
    vintage_records = {}
    source_proof_names = set()
    for kind, (source_name, provider) in source_groups.items():
        relative = f"source_proofs/{kind}.json"
        source_path = run_path / relative
        source_path.parent.mkdir(parents=True, exist_ok=True)
        source_path.write_bytes(f"proof-{kind}".encode())
        source_proof_names.add(relative)
        published_at = "2026-01-02T00:00:00+00:00" if kind == "label" else "2021-01-01T00:00:00+00:00"
        vintage_records[kind] = {
            "vintage_id": f"{kind}_vintage_test",
            "provider": provider,
            "source_name": source_name,
            "source_file": str(source_path.relative_to(root)).replace("/", "\\"),
            "source_sha256": _sha(source_path),
            "published_at_utc": published_at,
            "asof_verified": True,
        }
    quality = {
        "expected_grid_day_rows": rows,
        "actual_grid_day_rows": rows,
        "duplicate_grid_day_keys": 0,
        "positive_rows": 1,
        "weak_negative_rows": rows - 1,
        "unknown_label_rows": 0,
        "target_source_api_coverage_fraction": 1.0,
        "core_feature_completeness": 1.0,
        "label_settlement_maturity_verified": True,
        "operational_asof_eligible_rows": rows,
        "row_availability_provenance_coverage": 1.0,
        "progress_assessment": {"operational_asof_gate": "pass", "g3_gold_gate": "pass"},
    }
    output_names = [
        "gold/data_dictionary.json",
        "gold/grid_5000m.parquet",
        "quality_report.json",
        "source_manifest.json",
        *sorted(source_proof_names),
        *[f"gold/grid_daily_features/issue_year={year}/part-0.parquet"
          for year in refresh.PARTITION_YEARS],
        *[f"gold/grid_daily_labels/issue_year={year}/part-0.parquet"
          for year in refresh.PARTITION_YEARS],
    ]
    output_entries = []
    for index, relative in enumerate(output_names):
        path = run_path / Path(*relative.split("/"))
        path.parent.mkdir(parents=True, exist_ok=True)
        if "grid_daily_features" in relative or "grid_daily_labels" in relative:
            year = int(relative.split("issue_year=", 1)[1].split("/", 1)[0])
            issue = pd.Timestamp(f"{year}-12-01T00:00:00+00:00")
            if "grid_daily_features" in relative:
                frame = pd.DataFrame({
                    "grid_id": [f"cell-{year}"],
                    "issue_time_utc": [issue],
                    "max_input_available_at_utc": [issue - timedelta(hours=1)],
                    "feature_asof_gate": ["pass"],
                    "asof_compliant": [True],
                    "availability_provenance_status": ["source_archive_verified"],
                    "weather_available_at_utc": [issue - timedelta(hours=5)],
                    "forest_available_at_utc": [issue - timedelta(days=30)],
                    "terrain_available_at_utc": [issue - timedelta(days=20)],
                    "fire_history_available_at_utc": [issue - timedelta(hours=3)],
                    "weather_vintage_id": [vintage_records["weather"]["vintage_id"]],
                    "forest_vintage_id": [vintage_records["forest"]["vintage_id"]],
                    "terrain_vintage_id": [vintage_records["terrain"]["vintage_id"]],
                    "fire_history_vintage_id": [vintage_records["fire_history"]["vintage_id"]],
                })
            else:
                frame = pd.DataFrame({
                    "grid_id": [f"cell-{year}"],
                    "issue_time_utc": [issue],
                    "target_start_utc": [issue],
                    "target_end_utc": [issue + timedelta(hours=24)],
                    "label_available_at_utc": [pd.Timestamp("2026-01-02T00:00:00+00:00")],
                    "label_availability_method": ["provider_archived_publication_time"],
                    "label_settlement_status": ["provider_verified_settled"],
                    "label_vintage_id": [vintage_records["label"]["vintage_id"]],
                })
            frame.to_parquet(path, index=False)
        elif relative in source_proof_names:
            pass
        else:
            path.write_bytes(f"artifact-{index}".encode())
        output_entries.append({
            "name": str(path.relative_to(root)).replace("/", "\\"),
            "sha256": _sha(path),
            "bytes": path.stat().st_size,
        })
    (run_path / "quality_report.json").write_text(json.dumps(quality), encoding="utf-8")
    # Refresh the inventory entry for quality_report after writing its JSON.
    quality_path = run_path / "quality_report.json"
    entry = next(item for item in output_entries if item["name"].endswith("quality_report.json"))
    entry.update({"sha256": _sha(quality_path), "bytes": quality_path.stat().st_size})
    manifest = {
        "run_id": gold_id,
        "status": status,
        "quality": {key: value for key, value in quality.items() if key != "progress_assessment"},
        "progress_assessment": {"operational_asof_gate": "pass", "g3_gold_gate": "pass"},
        "operational_source_vintages": vintage_records,
        "period": {"target_horizon_hours": 24},
        "weather_source": {"operational_usable": True, "asof_compliant": True,
                           "vintage_id": vintage_records["weather"]["vintage_id"]},
        "label_source": {"exact_available_at": "2026-01-02T00:00:00+00:00",
                         "vintage_id": vintage_records["label"]["vintage_id"]},
        "outputs": output_entries,
    }
    (run_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    source_manifest = {
        "run_id": gold_id,
        "operational_source_vintages": vintage_records,
        "sources": [{
            "source": source_name,
            "files": [{"name": record["source_file"], "sha256": record["source_sha256"]}],
        } for source_name, record in [(record["source_name"], record)
                                      for record in vintage_records.values()]],
    }
    (run_path / "source_manifest.json").write_text(json.dumps(source_manifest), encoding="utf-8")
    # Refresh source manifest hash after writing its final contents.
    entry = next(item for item in output_entries if item["name"].endswith("source_manifest.json"))
    source_path = run_path / "source_manifest.json"
    entry.update({"sha256": _sha(source_path), "bytes": source_path.stat().st_size})
    (run_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    return run_path, manifest, quality


def _write_model(root: Path, gold_id: str, model_id: str = "model_test") -> Path:
    model_path = root / "data" / "wildfire_risk_models" / model_id
    model_path.mkdir(parents=True)
    (model_path / "predictions").mkdir()
    evaluation = {"selected_model_test": {"brier": 0.2, "average_precision": 0.1}}
    reproducibility = {"verified": True}
    files = {
        "model.joblib": b"model-artifact",
        "evaluation.json": json.dumps(evaluation).encode(),
        "predictions/heldout_test.parquet": b"predictions",
        "predictions/heldout_test_latest_day.geojson": b"{}",
        "reliability_test.png": b"png",
        "reproducibility_check.json": json.dumps(reproducibility).encode(),
    }
    artifacts = {}
    for relative, content in files.items():
        path = model_path / Path(*relative.split("/"))
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        artifacts[relative] = {"sha256": _sha(path), "bytes": path.stat().st_size}
    model_artifact = model_path / "model.joblib"
    report = {
        "status": "complete",
        "gold_run_id": gold_id,
        "retrospective_only": True,
        "artifact_reproducibility": reproducibility,
        "artifacts": artifacts,
        "model_artifact": str(model_artifact.relative_to(root)).replace("/", "\\"),
        "evaluation_file": str((model_path / "evaluation.json").relative_to(root)).replace("/", "\\"),
        "predictions": {
            "heldout_test_parquet": str((model_path / "predictions" / "heldout_test.parquet")
                                         .relative_to(root)).replace("/", "\\"),
            "heldout_latest_day_geojson": str((model_path / "predictions" / "heldout_test_latest_day.geojson")
                                              .relative_to(root)).replace("/", "\\"),
        },
        "evaluation": evaluation,
        "model_sha256": _sha(model_artifact),
        "algorithm": {"selected_by_validation_brier": "xgb"},
    }
    (model_path / "report.json").write_text(json.dumps(report), encoding="utf-8")
    return model_path


def _args(**overrides):
    values = {
        "execute": True,
        "run_id": "refresh_test",
        "gold_run_id": "gold_test",
        "reuse_source_run_id": None,
        "resume_from_refresh_run_id": None,
        "models": "xgb",
        "n_jobs": 1,
        "seed": 42,
        "skip_spatial_holdout": True,
        "operational": False,
        "offline_only": False,
        "model_run_id": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def test_dry_run_writes_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    result = refresh.run(_args(execute=False, gold_run_id=None))
    plan = json.loads(capsys.readouterr().out)
    assert result is None
    assert plan["network_or_data_writes_performed"] is False
    assert not (tmp_path / "data").exists()


def test_dry_run_execute_command_preserves_local_plan_and_model_options(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    args = _args(execute=False, run_id="refresh_local", gold_run_id="gold_test",
                 reuse_source_run_id=None, resume_from_refresh_run_id=None,
                 model_run_id="model_local", models="rf,xgb", n_jobs=3, seed=7,
                 skip_spatial_holdout=True, operational=True)
    args.bootstrap_replicates = 13

    refresh.run(args)
    plan = json.loads(capsys.readouterr().out)
    expected = [
        sys.executable, str(tmp_path / "refresh_wildfire_risk.py"), "--execute",
        "--run-id", "refresh_local", "--gold-run-id", "gold_test",
        "--model-run-id", "model_local", "--models", "rf,xgb", "--n-jobs", "3",
        "--seed", "7", "--bootstrap-replicates", "13",
        "--skip-spatial-holdout", "--operational",
    ]
    assert plan["execute_command"] == subprocess.list2cmdline(expected)
    assert "fetch FIRMS" not in " ".join(plan["actions"])
    assert any("skip spatial-block holdout" in action for action in plan["actions"])
    assert not (tmp_path / "data").exists()


def test_dry_run_resume_command_keeps_original_resume_argument(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    failed = tmp_path / "data" / "wildfire_refresh" / "refresh_failed"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "failed",
        "gold_run_id": "gold_partial",
        "stages": [{"name": "fetch_and_build_gold", "status": "failed",
                    "run_id": "gold_partial"}],
    }), encoding="utf-8")
    (tmp_path / "data" / "wildfire_risk" / "gold_partial").mkdir(parents=True)
    args = _args(execute=False, run_id="refresh_retry", gold_run_id=None,
                 reuse_source_run_id=None, resume_from_refresh_run_id="refresh_failed")

    refresh.run(args)
    plan = json.loads(capsys.readouterr().out)
    command = [sys.executable, str(tmp_path / "refresh_wildfire_risk.py"), "--execute",
               "--run-id", "refresh_retry", "--resume-from-refresh-run-id", "refresh_failed",
               "--models", "xgb", "--n-jobs", "1", "--seed", "42",
               "--bootstrap-replicates", "100", "--expect-resume-strategy",
               "rebuild_with_verified_source_cache", "--skip-spatial-holdout"]
    assert plan["reuse_source_run_id"] == "gold_partial"
    assert plan["resume_strategy"] == "rebuild_with_verified_source_cache"
    assert plan["resume_strategy_guard"] == "rebuild_with_verified_source_cache"
    assert "fetch missing sources" in " ".join(plan["actions"])
    assert plan["execute_command"] == subprocess.list2cmdline(command)
    assert not (tmp_path / "data" / "wildfire_refresh" / "refresh_retry").exists()


def test_resume_execution_aborts_if_strategy_changed_since_dry_run(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    failed = tmp_path / "data" / "wildfire_refresh" / "refresh_failed"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "failed",
        "gold_run_id": "gold_missing_now",
        "stages": [{"name": "fetch_and_build_gold", "status": "failed",
                    "run_id": "gold_missing_now"}],
    }), encoding="utf-8")
    args = _args(execute=True, run_id="refresh_retry", gold_run_id=None,
                 reuse_source_run_id=None, resume_from_refresh_run_id="refresh_failed")
    args.expect_resume_strategy = "reuse_verified_completed_gold"

    with pytest.raises(ValueError, match="resume_strategy_changed_since_dry_run"):
        refresh.run(args)
    assert not (tmp_path / "data" / "wildfire_refresh" / "refresh_retry").exists()


def test_dry_run_source_reuse_plan_warns_that_missing_inputs_may_be_fetched(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    args = _args(execute=False, run_id="refresh_cache", gold_run_id=None,
                 reuse_source_run_id="source_cache", resume_from_refresh_run_id=None,
                 skip_spatial_holdout=False)

    refresh.run(args)
    plan = json.loads(capsys.readouterr().out)
    command = plan["execute_command"]
    assert plan["reuse_source_run_id"] == "source_cache"
    assert any("fetch missing sources" in action for action in plan["actions"])
    assert "--reuse-source-run-id source_cache" in command
    assert "--gold-run-id" not in command
    assert "--resume-from-refresh-run-id" not in command
    assert plan["network_or_data_writes_performed"] is False
    assert not (tmp_path / "data" / "wildfire_refresh" / "refresh_cache").exists()


def test_offline_only_source_reuse_dry_run_disables_network_and_passes_guard(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    args = _args(execute=False, run_id="refresh_offline", gold_run_id=None,
                 reuse_source_run_id="source_cache_one, source_cache_two", offline_only=True)

    refresh.run(args)
    plan = json.loads(capsys.readouterr().out)

    assert plan["offline_only"] is True
    assert plan["network_disabled"] is True
    assert "abort on any cache miss with network disabled" in plan["actions"][0]
    assert "--offline-only" in plan["execute_command"]
    assert "--reuse-source-run-id source_cache_one,source_cache_two" in plan["execute_command"]
    assert plan["network_or_data_writes_performed"] is False
    assert not (tmp_path / "data" / "wildfire_refresh" / "refresh_offline").exists()


def test_offline_only_requires_existing_gold_or_source_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", tmp_path / "data" / "wildfire_refresh")
    monkeypatch.setattr(refresh, "LOCK_PATH", tmp_path / "data" / "wildfire_refresh" / ".refresh.lock")
    args = _args(execute=False, run_id="refresh_offline_missing", gold_run_id=None,
                 reuse_source_run_id=None, offline_only=True)

    with pytest.raises(ValueError, match="offline_only_requires_existing_gold_or_verified_source_cache"):
        refresh.run(args)
    assert not (tmp_path / "data").exists()


@pytest.mark.parametrize("value", ["source_a,,source_b", "source_a,.", "source_a,SOURCE_A"])
def test_source_cache_run_id_list_rejects_empty_unsafe_or_duplicate_ids(value):
    with pytest.raises(ValueError):
        refresh.safe_source_run_ids(value)


@pytest.mark.parametrize("value", [".", "..", "../outside", "a/b", "CON", "nul.txt", "LPT9", "run."])
def test_safe_ids_reject_path_components(value):
    with pytest.raises(ValueError, match="invalid_run_id"):
        refresh.safe_id(value, "run_id")


@pytest.mark.parametrize("value", ["CON", "nul.txt", "LPT9", "model."])
def test_model_run_ids_reject_windows_reserved_names(value):
    from wildfire_risk_model import safe_model_run_id
    with pytest.raises(ValueError, match="invalid_model_run_id"):
        safe_model_run_id(value)


def test_run_lock_serializes_processes_and_releases_after_exception(tmp_path, monkeypatch):
    lock_path = tmp_path / "wildfire_refresh" / ".refresh.lock"
    monkeypatch.setattr(refresh, "LOCK_PATH", lock_path)
    with pytest.raises(RuntimeError, match="sentinel"):
        with refresh.RunLock():
            assert refresh.refresh_lock_is_held()
            with pytest.raises(RuntimeError, match="already_running"):
                with refresh.RunLock():
                    pass
            raise RuntimeError("sentinel")
    assert lock_path.is_file()
    assert "status=released" in lock_path.read_text(encoding="utf-8")
    assert not refresh.refresh_lock_is_held()
    with refresh.RunLock():
        assert refresh.refresh_lock_is_held()


def test_run_lock_rejects_a_second_os_process(tmp_path, monkeypatch):
    lock_path = tmp_path / "wildfire_refresh" / ".refresh.lock"
    monkeypatch.setattr(refresh, "LOCK_PATH", lock_path)
    child_code = (
        "import sys; from pathlib import Path; import refresh_wildfire_risk as r; "
        "r.LOCK_PATH=Path(sys.argv[1]); r.RunLock().__enter__()"
    )
    with refresh.RunLock():
        child = subprocess.run([sys.executable, "-c", child_code, str(lock_path)], cwd=refresh.ROOT,
                               capture_output=True, text=True, check=False)
        assert child.returncode != 0
        assert "refresh_already_running" in child.stderr


def test_run_lock_recovers_kernel_unlocked_dead_owner_marker(tmp_path, monkeypatch):
    lock_path = tmp_path / "wildfire_refresh" / ".refresh.lock"
    lock_path.parent.mkdir(parents=True)
    lock_path.write_text(f"status=running\npid={os.getpid()}\nstarted_utc=old\n", encoding="utf-8")
    monkeypatch.setattr(refresh, "LOCK_PATH", lock_path)
    with refresh.RunLock() as lock:
        os.lseek(lock.fd, 0, os.SEEK_SET)
        marker = os.read(lock.fd, 4096).decode("utf-8")
        assert f"pid={os.getpid()}" in marker
        assert "status=running" in marker


def test_interrupted_resume_refuses_a_live_run_lock(tmp_path, monkeypatch):
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    failed = refresh_root / "refresh_interrupted"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({"status": "running", "stages": []}), encoding="utf-8")
    with refresh.RunLock():
        with pytest.raises(RuntimeError, match="resume_refresh_still_running"):
            refresh.resume_plan("refresh_interrupted")
    assert refresh.resume_plan("refresh_interrupted") == (None, None, "retry_collection")


def test_gold_output_inventory_detects_corruption_and_traversal(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, _ = _write_gold(tmp_path)
    result = refresh.verify_gold_outputs(run_path, manifest)
    assert result["verified_files"] == len(manifest["outputs"])
    assert result["verified_bytes"] > 0

    feature = run_path / "gold" / "grid_daily_features" / f"issue_year={refresh.PARTITION_YEARS[0]}" / "part-0.parquet"
    original = feature.read_bytes()
    feature.write_bytes(b"x" * feature.stat().st_size)
    with pytest.raises(ValueError, match="sha256_mismatch"):
        refresh.verify_gold_outputs(run_path, manifest)

    feature.write_bytes(original)
    manifest["outputs"].append({"name": "../outside", "sha256": "0" * 64, "bytes": 0})
    with pytest.raises(ValueError, match="artifact_path_invalid"):
        refresh.verify_gold_outputs(run_path, manifest)


@pytest.mark.parametrize("name", ["C:/outside", "folder/NUL.txt", "folder/file:stream", "folder/trailing."])
def test_artifact_path_rejects_windows_escape_names(tmp_path, name):
    with pytest.raises(ValueError, match="artifact_path_invalid"):
        refresh._safe_artifact_path(tmp_path, name, tmp_path)


def test_model_output_inventory_verifies_hashes_and_gold_lineage(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    model_path = _write_model(tmp_path, "gold_test")
    report = json.loads((model_path / "report.json").read_text(encoding="utf-8"))
    result = refresh.verify_model_outputs(model_path, report, "gold_test")
    assert result["verified_files"] == 6
    with pytest.raises(ValueError, match="model_orchestrator_integrity_missing"):
        refresh.verify_model_outputs(model_path, report, "gold_test", require_integrity=True)
    (model_path / "orchestrator_integrity.json").write_text(json.dumps({
        "refresh_run_id": "refresh_test",
        "model_run_id": model_path.name,
        "gold_run_id": "gold_test",
        "model_report_sha256": result["report_sha256"],
        "evaluation_sha256": result["evaluation_sha256"],
        "model_sha256": result["model_sha256"],
    }), encoding="utf-8")
    assert refresh.verify_model_outputs(model_path, report, "gold_test")[
        "orchestrator_integrity_sha256"] == _sha(model_path / "orchestrator_integrity.json")

    inconsistent_path = _write_model(tmp_path, "gold_test", "model_report_mismatch")
    inconsistent_report = json.loads((inconsistent_path / "report.json").read_text(encoding="utf-8"))
    inconsistent_report["evaluation"] = {"selected_model_test": {"brier": 0.9}}
    (inconsistent_path / "report.json").write_text(json.dumps(inconsistent_report), encoding="utf-8")
    with pytest.raises(ValueError, match="model_report_evaluation_mismatch"):
        refresh.verify_model_outputs(inconsistent_path, inconsistent_report, "gold_test")
    missing_report = dict(report)
    missing_report["artifacts"] = dict(report["artifacts"])
    missing_report["artifacts"].pop("predictions/heldout_test_latest_day.geojson")
    (model_path / "report.json").write_text(json.dumps(missing_report), encoding="utf-8")
    with pytest.raises(ValueError, match="model_referenced_artifact_not_in_inventory"):
        refresh.verify_model_outputs(model_path, missing_report, "gold_test")
    (model_path / "report.json").write_text(json.dumps(report), encoding="utf-8")

    spatial_path = _write_model(tmp_path, "gold_test", "model_missing_spatial_artifact")
    spatial_report = json.loads((spatial_path / "report.json").read_text(encoding="utf-8"))
    spatial_report["evaluation"]["spatial_holdout"] = {"test_metrics": {}}
    (spatial_path / "report.json").write_text(json.dumps(spatial_report), encoding="utf-8")
    with pytest.raises(ValueError, match="model_required_outputs_missing_spatial_holdout_model.joblib"):
        refresh.verify_model_outputs(spatial_path, spatial_report, "gold_test")
    with pytest.raises(ValueError, match="gold_run_mismatch"):
        refresh.verify_model_outputs(model_path, report, "other_gold")
    evaluation = model_path / "evaluation.json"
    evaluation.write_bytes(b"x" * evaluation.stat().st_size)
    with pytest.raises(ValueError, match="sha256_mismatch"):
        refresh.verify_model_outputs(model_path, report, "gold_test")


def test_operational_gate_requires_quality_manifest_source_vintages_and_row_evidence(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, quality = _write_gold(tmp_path)
    assert refresh.operational_gate_failures(manifest, quality, run_path) == []
    assert "operational_row_evidence_not_verified" in refresh.operational_gate_failures(manifest, quality)
    manifest["weather_source"]["operational_usable"] = False
    quality["progress_assessment"]["operational_asof_gate"] = "fail_retrospective_sources"
    failures = refresh.operational_gate_failures(manifest, quality, run_path)
    assert "weather_source_not_operational" in failures
    assert "quality_operational_asof_gate_not_pass" in failures


@pytest.mark.parametrize("settlement", [
    "estimated_settled_unverified", "provider_verified_not_settled", "Provider_verified_settled"])
def test_operational_row_gate_rejects_future_feature_and_unverified_label(tmp_path, monkeypatch, settlement):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, quality = _write_gold(tmp_path)
    feature_path = run_path / "gold" / "grid_daily_features" / f"issue_year={refresh.PARTITION_YEARS[0]}" / "part-0.parquet"
    features = pd.read_parquet(feature_path)
    features.loc[0, "max_input_available_at_utc"] = features.loc[0, "issue_time_utc"] + timedelta(hours=1)
    features.to_parquet(feature_path, index=False)
    label_path = run_path / "gold" / "grid_daily_labels" / f"issue_year={refresh.PARTITION_YEARS[0]}" / "part-0.parquet"
    labels = pd.read_parquet(label_path)
    labels.loc[0, "label_settlement_status"] = settlement
    labels.to_parquet(label_path, index=False)
    failures = refresh.operational_gate_failures(manifest, quality, run_path)
    assert f"feature_available_at_after_issue_or_missing_{refresh.PARTITION_YEARS[0]}" in failures
    assert f"label_settlement_not_provider_verified_{refresh.PARTITION_YEARS[0]}" in failures


def test_operational_row_gate_checks_target_interval_partition_and_join_key(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, quality = _write_gold(tmp_path)
    year = refresh.PARTITION_YEARS[0]
    feature_path = run_path / "gold" / "grid_daily_features" / f"issue_year={year}" / "part-0.parquet"
    label_path = run_path / "gold" / "grid_daily_labels" / f"issue_year={year}" / "part-0.parquet"
    features = pd.read_parquet(feature_path)
    labels = pd.read_parquet(label_path)
    labels.loc[0, "target_end_utc"] = labels.loc[0, "target_end_utc"] + timedelta(hours=1)
    labels.loc[0, "grid_id"] = "another-cell"
    features.loc[0, "weather_available_at_utc"] = features.loc[0, "issue_time_utc"] + timedelta(minutes=1)
    labels.to_parquet(label_path, index=False)
    features.to_parquet(feature_path, index=False)
    failures = refresh.operational_gate_failures(manifest, quality, run_path)
    assert f"label_target_interval_mismatch_{year}" in failures
    assert f"weather_available_at_after_issue_or_missing_{year}" in failures
    assert f"feature_label_key_mismatch_{year}" in failures


def test_operational_row_gate_rejects_availability_before_source_vintage_publication(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, quality = _write_gold(tmp_path)
    year = refresh.PARTITION_YEARS[-1]
    feature_path = run_path / "gold" / "grid_daily_features" / f"issue_year={year}" / "part-0.parquet"
    features = pd.read_parquet(feature_path)
    features.loc[0, "weather_available_at_utc"] = pd.Timestamp("2020-01-01T00:00:00+00:00")
    features.to_parquet(feature_path, index=False)
    label_path = run_path / "gold" / "grid_daily_labels" / f"issue_year={year}" / "part-0.parquet"
    labels = pd.read_parquet(label_path)
    labels.loc[0, "label_available_at_utc"] = pd.Timestamp("2025-12-03T00:00:00+00:00")
    labels.to_parquet(label_path, index=False)
    failures = refresh.operational_gate_failures(manifest, quality, run_path)
    assert f"weather_available_at_precedes_vintage_publication_{year}" in failures
    assert f"label_available_at_precedes_vintage_publication_{year}" in failures


def test_operational_row_gate_rejects_duplicate_grid_day_keys(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    run_path, manifest, quality = _write_gold(tmp_path)
    year = refresh.PARTITION_YEARS[0]
    for layer in ("features", "labels"):
        root = run_path / "gold" / ("grid_daily_features" if layer == "features" else "grid_daily_labels")
        path = root / f"issue_year={year}" / "part-0.parquet"
        frame = pd.read_parquet(path)
        pd.concat([frame, frame], ignore_index=True).to_parquet(path, index=False)
    failures = refresh.operational_gate_failures(manifest, quality, run_path)
    assert f"feature_grid_day_keys_not_unique_and_ordered_{year}" in failures


def test_resume_reuses_verified_complete_gold_or_partial_source_cache(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    gold_path, manifest, _ = _write_gold(tmp_path, "gold_complete")
    manifest_hash = refresh.verify_gold_outputs(gold_path, manifest)["manifest_sha256"]
    failed = refresh_root / "refresh_failed"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "failed", "gold_run_id": "gold_complete",
        "stages": [{"name": "quality_gate", "manifest_sha256": manifest_hash}]}), encoding="utf-8")
    assert refresh.resume_plan("refresh_failed") == (
        "gold_complete", None, "reuse_verified_completed_gold")

    partial = tmp_path / "data" / "wildfire_risk" / "gold_partial"
    partial.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "failed", "stages": [{"name": "fetch_and_build_gold", "run_id": "gold_partial"}]}),
        encoding="utf-8")
    assert refresh.resume_plan("refresh_failed") == (
        None, "gold_partial", "rebuild_with_verified_source_cache")


def test_resume_rejects_changed_completed_gold_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    gold_path, manifest, _ = _write_gold(tmp_path, "gold_resume")
    manifest_hash = refresh.verify_gold_outputs(gold_path, manifest)["manifest_sha256"]
    failed = refresh_root / "refresh_failed"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "failed", "gold_run_id": "gold_resume",
        "stages": [{"name": "quality_gate", "manifest_sha256": manifest_hash}],
    }), encoding="utf-8")
    assert refresh.resume_plan("refresh_failed")[2] == "reuse_verified_completed_gold"

    manifest["resume_audit_note"] = "changed after the previous refresh recorded its digest"
    (gold_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    assert refresh.resume_plan("refresh_failed") == (
        None, "gold_resume", "rebuild_with_verified_source_cache")


def test_interrupted_local_gold_run_keeps_gold_id_for_source_cache_resume(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    gold_path, _, _ = _write_gold(tmp_path, "gold_local")
    interrupted = refresh_root / "refresh_local_gold"
    interrupted.mkdir(parents=True)
    (interrupted / "run.json").write_text(json.dumps({
        "status": "running", "gold_run_id": "gold_local",
        "stages": [{"name": "use_existing_gold", "status": "complete", "run_id": "gold_local"}],
    }), encoding="utf-8")
    assert refresh.resume_plan("refresh_local_gold") == (
        None, "gold_local", "rebuild_with_verified_source_cache")


@pytest.mark.parametrize("builder_stage", [
    {"name": "fetch_and_build_gold", "status": "running", "run_id": "gold_partial"},
    {"name": "fetch_and_build_gold", "status": "running", "run_id": "gold_partial", "builder_pid": os.getpid()},
])
def test_resume_refuses_missing_or_live_builder_pid(tmp_path, monkeypatch, builder_stage):
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    (tmp_path / "data" / "wildfire_risk" / "gold_partial").mkdir(parents=True)
    failed = refresh_root / "refresh_interrupted"
    failed.mkdir(parents=True)
    (failed / "run.json").write_text(json.dumps({
        "status": "running", "stages": [builder_stage],
    }), encoding="utf-8")
    expected = ("resume_gold_builder_pid_missing" if "builder_pid" not in builder_stage
                else "resume_gold_builder_still_running")
    with pytest.raises(RuntimeError, match=expected):
        refresh.resume_plan("refresh_interrupted")


def test_resume_command_reuses_partial_source_id_and_builds_new_run(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    (tmp_path / ".env").write_text("FIRMS_MAP_KEY=test-only-placeholder\n", encoding="utf-8")
    (refresh_root / "refresh_failed").mkdir(parents=True)
    (refresh_root / "refresh_failed" / "run.json").write_text(json.dumps({
        "status": "failed",
        "stages": [{"name": "fetch_and_build_gold", "status": "failed", "run_id": "gold_partial"}],
    }), encoding="utf-8")
    (tmp_path / "data" / "wildfire_risk" / "gold_partial").mkdir(parents=True)
    gold_id = "risk_2022_2025_retry"
    gold_path, manifest, quality = _write_gold(tmp_path, gold_id)
    model_path = _write_model(tmp_path, gold_id)
    monkeypatch.setattr(refresh, "validate_gold_run",
                        lambda requested_id: (gold_path, manifest, quality, gold_path / "gold" / "grid_daily_labels"))
    monkeypatch.setattr(refresh, "train", lambda requested_id, **kwargs: model_path)
    calls = []

    class FakeBuilder:
        pid = 123456789

        def wait(self):
            return 0

    def fake_builder(command, **kwargs):
        calls.append(command)
        return FakeBuilder()

    monkeypatch.setattr(refresh.subprocess, "Popen", fake_builder)
    result = refresh.run(_args(
        run_id="refresh_retry",
        gold_run_id=None,
        resume_from_refresh_run_id="refresh_failed",
    ))
    state = json.loads((result / "run.json").read_text(encoding="utf-8"))
    assert state["status"] == "complete"
    assert state["resume_strategy"] == "rebuild_with_verified_source_cache"
    assert "--reuse-source-run-id" in calls[0]
    assert "gold_partial" in calls[0]


def test_gold_quality_mismatch_is_rejected():
    manifest = {"quality": {"actual_grid_day_rows": 9}}
    quality = {"actual_grid_day_rows": 10}
    with pytest.raises(ValueError, match="gold_manifest_quality_mismatch_actual_grid_day_rows"):
        refresh.verify_gold_quality_consistency(manifest, quality)


def test_offline_existing_gold_run_skips_builder_and_verifies_model(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    gold_path, manifest, quality = _write_gold(tmp_path)
    model_path = _write_model(tmp_path, "gold_test")
    monkeypatch.setattr(refresh, "validate_gold_run",
                        lambda gold_id: (gold_path, manifest, quality, gold_path / "gold" / "grid_daily_labels"))
    monkeypatch.setattr(refresh, "train", lambda *args, **kwargs: model_path)

    def fail_if_builder_called(*args, **kwargs):
        raise AssertionError("offline Gold mode must not call the source builder")

    monkeypatch.setattr(refresh.subprocess, "Popen", fail_if_builder_called)
    result = refresh.run(_args())
    state = json.loads((result / "run.json").read_text(encoding="utf-8"))
    assert state["status"] == "complete"
    assert state["stages"][1]["verified_output_files"] == len(manifest["outputs"])
    assert state["stages"][2]["verified_artifact_files"] == 6


def test_operational_gate_fails_before_train(tmp_path, monkeypatch):
    monkeypatch.setattr(refresh, "ROOT", tmp_path)
    refresh_root = tmp_path / "data" / "wildfire_refresh"
    monkeypatch.setattr(refresh, "REFRESH_ROOT", refresh_root)
    monkeypatch.setattr(refresh, "LOCK_PATH", refresh_root / ".refresh.lock")
    gold_path, manifest, quality = _write_gold(tmp_path)
    quality["operational_asof_eligible_rows"] = 0
    manifest["quality"]["operational_asof_eligible_rows"] = 0
    (gold_path / "quality_report.json").write_text(json.dumps(quality), encoding="utf-8")
    entry = next(item for item in manifest["outputs"] if item["name"].endswith("quality_report.json"))
    quality_path = gold_path / "quality_report.json"
    entry.update({"sha256": _sha(quality_path), "bytes": quality_path.stat().st_size})
    (gold_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(refresh, "validate_gold_run",
                        lambda gold_id: (gold_path, manifest, quality, gold_path / "gold" / "grid_daily_labels"))

    def fail_if_train_called(*args, **kwargs):
        raise AssertionError("operational gate must fail before training")

    monkeypatch.setattr(refresh, "train", fail_if_train_called)
    with pytest.raises(RuntimeError, match="operational_gate_failed"):
        refresh.run(_args(operational=True, run_id="refresh_operational_fail"))
    state = json.loads((refresh_root / "refresh_operational_fail" / "run.json").read_text(encoding="utf-8"))
    assert state["status"] == "failed"
    assert "operational_asof_coverage_incomplete" in state["error"]
