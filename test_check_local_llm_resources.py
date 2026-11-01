from __future__ import annotations

from pathlib import Path

import check_local_llm_resources as resource_check


def _model_fixture(tmp_path: Path, monkeypatch) -> None:
    model_path = tmp_path / "model.gguf"
    model_path.write_bytes(b"fixture")
    monkeypatch.setattr(resource_check, "MODEL_PATH", model_path)


def test_low_available_ram_warns_before_model_launch(tmp_path, monkeypatch, capsys):
    _model_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(
        resource_check, "physical_memory_status", lambda: (23.73, 2.86, 87)
    )

    assert resource_check.main() == 2
    output = capsys.readouterr().out
    assert "RAM kha dung: 2.86/23.73 GiB" in output
    assert "peak tong model + assistant + Edge da do la 5.90 GiB" in output
    assert "CANH BAO" in output


def test_sufficient_ram_does_not_raise_low_memory_warning(tmp_path, monkeypatch, capsys):
    _model_fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(
        resource_check, "physical_memory_status", lambda: (23.73, 6.25, 74)
    )

    assert resource_check.main() == 0
    assert "RAM kha dung cao hon peak tham chieu" in capsys.readouterr().out


def test_missing_model_fails_before_reading_memory(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(resource_check, "MODEL_PATH", tmp_path / "missing.gguf")
    monkeypatch.setattr(
        resource_check,
        "physical_memory_status",
        lambda: (_ for _ in ()).throw(AssertionError("must not inspect memory")),
    )

    assert resource_check.main() == 1
    assert "Khong tim thay model local" in capsys.readouterr().out


def test_launcher_requires_low_memory_confirmation_before_key_or_model_start():
    launcher = Path(__file__).with_name("CHAY_AI_LOCAL_MODEL.cmd")
    content = launcher.read_text(encoding="utf-8")
    preflight = content.index("check_local_llm_resources.py")
    preflight_only = content.index('if /I "%~1"=="--preflight-only" exit /b %ERRORLEVEL%')
    low_memory_label = content.index("\n:LowMemory\n")
    prompt = content.index("[y/N]")
    default_no = content.index('if /I not "%CONTINUE%"=="Y"')
    key_creation_label = content.index("\n:CreateKey\n")
    key_file_check = content.index('if not exist "%LLAMA_KEY%"')
    server_start_label = content.index("\n:StartServer\n")

    assert (
        preflight < preflight_only < low_memory_label < prompt < default_no
        < key_creation_label < key_file_check < server_start_label
    )
