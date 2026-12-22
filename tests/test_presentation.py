"""Unit tests for plain-language business abstraction helpers."""

from __future__ import annotations

from src.presentation import (
    compute_overall_health,
    humanize_file_status,
    humanize_issue_code,
    humanize_rejection_reason,
    next_action_for_status,
    summarize_latest_change,
)


def test_humanize_helpers() -> None:
    assert humanize_issue_code("MISSING_REQUIRED_COLUMNS") == "Missing required column(s)"
    assert humanize_issue_code("EXCESSIVE_NULL_RATE") == "Too many blank values"
    assert humanize_file_status("QUARANTINED") == "Needs review"
    assert humanize_file_status("LOADED") == "Ready for reporting"
    assert "re-upload" in next_action_for_status("QUARANTINED").lower()
    assert humanize_rejection_reason("Missing required column(s): ['unit_price']") == "Missing required column(s)"
    assert humanize_rejection_reason(None) == "None"


def test_compute_overall_health_levels() -> None:
    lvl_g, msg_g, _ = compute_overall_health(files_rejected=0, reconciliation_passed=True, dq_score=96.0)
    assert lvl_g == "green"
    assert "ready for reporting" in msg_g.lower()

    lvl_y, msg_y, _ = compute_overall_health(files_rejected=2, reconciliation_passed=True, dq_score=96.0)
    assert lvl_y == "yellow"
    assert "need attention" in msg_y.lower()

    lvl_r, msg_r, _ = compute_overall_health(files_rejected=0, reconciliation_passed=False, dq_score=96.0)
    assert lvl_r == "red"
    assert "issues detected" in msg_r.lower()

    lvl_r2, _, _ = compute_overall_health(files_rejected=0, reconciliation_passed=True, dq_score=96.0, failed_steps=1)
    assert lvl_r2 == "red"


def test_summarize_latest_change() -> None:
    assert "first recorded" in summarize_latest_change({"files_loaded": 4}, None).lower()
    unchanged = summarize_latest_change(
        {"files_loaded": 0, "files_quarantined": 0, "files_skipped_unchanged": 7, "overall_dq_score": 96.0},
        {"overall_dq_score": 96.0},
    )
    assert "no source files changed" in unchanged.lower()
    changed = summarize_latest_change(
        {"files_loaded": 2, "total_raw_rows_loaded": 120, "files_quarantined": 1, "files_skipped_unchanged": 4, "overall_dq_score": 97.5},
        {"overall_dq_score": 96.0},
    )
    assert "2 file(s) loaded" in changed
    assert "1 file(s) held back" in changed
    assert "up 1.5 pts" in changed
