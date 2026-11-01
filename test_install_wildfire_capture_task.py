from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parent
INSTALLER = ROOT / "INSTALL_WILDFIRE_CAPTURE_TASK.ps1"
_POWERSHELL_FALLBACK = (
    Path(os.environ.get("SystemRoot", r"C:\Windows"))
    / "System32"
    / "WindowsPowerShell"
    / "v1.0"
    / "powershell.exe"
)
POWERSHELL = shutil.which("powershell.exe") or (
    str(_POWERSHELL_FALLBACK) if _POWERSHELL_FALLBACK.is_file() else None
)
pytestmark = pytest.mark.skipif(
    POWERSHELL is None, reason="Windows PowerShell is required to test this installer"
)


def _run_installer(*arguments: str) -> subprocess.CompletedProcess[str]:
    environment = os.environ.copy()
    temporary_root = ROOT / ".codex_runtime_tmp"
    environment["TEMP"] = str(temporary_root)
    environment["TMP"] = str(temporary_root)
    return subprocess.run(
        [
            POWERSHELL,
            "-NoLogo",
            "-NoProfile",
            "-ExecutionPolicy",
            "Bypass",
            "-File",
            str(INSTALLER),
            *arguments,
        ],
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def test_capture_task_installer_defaults_to_offline_plan():
    result = _run_installer()

    assert result.returncode == 0
    assert "Plan only. No provider request or task registration is performed." in result.stdout
    assert "Registered task" not in result.stdout


def test_execute_without_install_does_not_contact_providers_or_register_task():
    result = _run_installer("-Execute")

    assert result.returncode == 0
    assert "Plan only. No provider request or task registration is performed." in result.stdout
    assert "Registered task" not in result.stdout


def test_capture_task_install_requires_explicit_execute():
    result = _run_installer(
        "-Install",
        "-IntervalHours",
        "6",
        "-IssueLeadMinutes",
        "90",
        "-ModelRunDelayHours",
        "8",
    )

    assert result.returncode != 0
    assert "requires -Execute" in result.stderr
    assert "Registered task" not in result.stdout
