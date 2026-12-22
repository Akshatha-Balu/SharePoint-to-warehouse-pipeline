"""Plain-language translation helpers for the client-facing dashboard view."""

from __future__ import annotations

from typing import Any

# Maps internal engineering codes/terms to clear business language.
ISSUE_CODE_LABELS: dict[str, str] = {
    "MISSING_REQUIRED_COLUMNS": "Missing required column(s)",
    "MISSING_SHEET": "Expected worksheet tab is missing",
    "PARSE_ERROR": "File could not be read properly",
    "EMPTY_FILE": "File contains no data rows",
    "EXCESSIVE_NULL_RATE": "Too many blank values",
    "OVERALL_NULL_RATE_EXCEEDED": "Too many blank values across the file",
    "NULL_IN_NON_NULLABLE": "Missing required value(s)",
    "INVALID_DATA_TYPE": "Unexpected number or date format",
    "OUT_OF_RANGE": "Value outside expected business range",
    "UNEXPECTED_DOMAIN_VALUE": "Unrecognized category or status value",
    "PATTERN_MISMATCH": "Incorrect ID or email format",
    "DUPLICATE_PRIMARY_KEY": "Duplicate record IDs found",
    "SCHEMA_DRIFT_EXTRA_COLUMNS": "Extra unexpected column(s) added",
}

FILE_STATUS_LABELS: dict[str, str] = {
    "LOADED": "Ready for reporting",
    "SKIPPED_UNCHANGED": "Up to date (no changes)",
    "QUARANTINED": "Needs review",
    "SKIPPED_KNOWN_QUARANTINED": "Still needs review",
    "DELETED_SOURCE": "Removed from SharePoint",
    "RENAMED_SOURCE": "Renamed in SharePoint",
    "UNMATCHED": "Unrecognized file type",
}

NEXT_ACTION_BY_STATUS: dict[str, str] = {
    "LOADED": "No action needed.",
    "SKIPPED_UNCHANGED": "No action needed.",
    "QUARANTINED": "Download the rejection report, fix the highlighted issue in Excel, and re-upload.",
    "SKIPPED_KNOWN_QUARANTINED": "Still awaiting a corrected file upload. Download the rejection report for details.",
    "DELETED_SOURCE": "Confirm with the file owner whether removal was intentional.",
    "RENAMED_SOURCE": "Confirm the new filename matches the agreed naming pattern.",
    "UNMATCHED": "Contact the data team to confirm whether this file should be added.",
}


def humanize_issue_code(code: str) -> str:
    """Translate a technical validation code into plain English."""
    return ISSUE_CODE_LABELS.get(str(code).upper(), str(code).replace("_", " ").capitalize())


def humanize_file_status(status: str) -> str:
    """Translate an ingestion status into client-friendly language."""
    return FILE_STATUS_LABELS.get(str(status).upper(), str(status).replace("_", " ").title())


def next_action_for_status(status: str) -> str:
    """Return a clear recommended next step for a business user."""
    return NEXT_ACTION_BY_STATUS.get(str(status).upper(), "Contact the data team if you have questions.")


def humanize_rejection_reason(reason: str | None) -> str:
    """Convert raw contract rejection strings into concise plain-language summaries."""
    if not reason or not str(reason).strip():
        return "None"
    text = str(reason)
    parts: list[str] = []
    lower = text.lower()
    if "missing required column" in lower:
        parts.append("Missing required column(s)")
    if "expected sheet" in lower:
        parts.append("Expected worksheet tab is missing")
    if "null rate" in lower:
        parts.append("Too many blank values")
    if "corrupted" in lower or "unreadable" in lower:
        parts.append("File could not be read properly")
    if "zero data rows" in lower:
        parts.append("File contains no data rows")
    if not parts:
        return text
    return "; ".join(parts)


def compute_overall_health(
    files_rejected: int,
    reconciliation_passed: bool,
    dq_score: float,
    failed_steps: int = 0,
) -> tuple[str, str, str]:
    """Return (level, headline, guidance) for the top green/yellow/red health banner."""
    if failed_steps > 0 or not reconciliation_passed:
        return (
            "red",
            "Important data quality issues detected",
            "Some numbers do not match or a processing step failed. Please review before sharing reports.",
        )
    if files_rejected > 0 or dq_score < 90.0:
        return (
            "yellow",
            "Some files need attention",
            "Core reporting numbers match, but one or more uploaded spreadsheets need review and correction.",
        )
    return (
        "green",
        "All data looks good — ready for reporting",
        "Every source file passed quality checks and all totals match across reports.",
    )


def summarize_latest_change(cur: dict[str, Any], prev: dict[str, Any] | None) -> str:
    """Produce a plain-English 'What changed since last time?' sentence."""
    if prev is None:
        return "This is the first recorded data refresh."
    cur_rows = int(cur.get("total_raw_rows_loaded", 0) or 0)
    cur_files = int(cur.get("files_loaded", 0) or 0)
    cur_skipped = int(cur.get("files_skipped_unchanged", 0) or 0)
    cur_rej = int(cur.get("files_quarantined", 0) or 0)
    dq_delta = float(cur.get("overall_dq_score", 0.0) or 0.0) - float(prev.get("overall_dq_score", 0.0) or 0.0)

    if cur_files == 0 and cur_rej == 0 and cur_skipped > 0:
        return f"No source files changed since the previous run — {cur_skipped} unchanged file(s) were skipped automatically."

    pieces = [f"{cur_files} file(s) loaded ({cur_rows:,} rows)"]
    if cur_rej > 0:
        pieces.append(f"{cur_rej} file(s) held back for review")
    if cur_skipped > 0:
        pieces.append(f"{cur_skipped} unchanged file(s) skipped")
    if abs(dq_delta) >= 0.05:
        direction = "up" if dq_delta > 0 else "down"
        pieces.append(f"trust index {direction} {abs(dq_delta):.1f} pts")
    return "Compared with the previous run: " + ", ".join(pieces) + "."
