from __future__ import annotations

import pytest

import wildfire_assistant as assistant


def sample_gold_record() -> dict:
    return {
        "run_id": "risk_sample",
        "kind": "forest_gold",
        "period": {"issue_start_utc": "2022-01-01", "issue_end_utc_inclusive": "2025-12-31"},
        "target": "FIRMS hotspot detection on tree cover during the following 24 hours.",
        "quality": {"actual_grid_day_rows": 1000, "positive_rows": 5,
                    "weak_negative_rows": 995, "unknown_label_rows": 0,
                    "target_source_api_coverage_fraction": 1.0,
                    "operational_asof_eligible_rows": 0,
                    "positive_prevalence": 0.005},
        "limitations": ["No-hit is a weak proxy.", "Source vintages are retrospective."],
        "evidence": ["manifest.json", "quality_report.json"],
    }


def test_offline_answer_keeps_proxy_and_operational_limitations():
    answer = assistant.offline_answer("Tóm tắt các giới hạn vận hành", sample_gold_record())
    assert "weak proxy" in answer
    assert "vận hành" in answer.casefold()
    assert "không phải dự báo đang hoạt động" in answer


def test_report_includes_run_scope_and_evidence():
    report = assistant.deterministic_report(sample_gold_record())
    assert "risk_sample" in report
    assert "2022-01-01" in report
    assert "Nguồn kiểm chứng" in report


def test_provider_url_requires_https_or_loopback(monkeypatch):
    monkeypatch.setenv("WILDFIRE_AI_BASE_URL", "http://example.com/v1")
    with pytest.raises(ValueError, match="must_use_https"):
        assistant._provider_url()


def test_provider_url_allows_loopback_http(monkeypatch):
    monkeypatch.setenv("WILDFIRE_AI_BASE_URL", "http://127.0.0.1:1234/v1")
    assert assistant._provider_url() == "http://127.0.0.1:1234/v1/chat/completions"
