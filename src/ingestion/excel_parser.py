"""Messy Excel parser that handles real-world SharePoint spreadsheet quirks.

Handles:
- Merged title banners and decorative top rows
- Shifted headers (auto-detects the header row using schema contract anchors)
- Column name drift / casing / punctuation / alias mapping
- Blank spacer rows and trailing summary rows ("Total", "Grand Total", etc.)
- Currency strings ("$1,234.50") preserved safely for validation & dbt typing
- Full row-level accounting so Excel -> Raw row counts reconcile with zero mystery drops
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import openpyxl
import pandas as pd

from src.config import SchemaContract, normalize_header

FOOTER_MARKERS = {"total", "grand total", "subtotal", "sub-total", "summary", "sum"}


@dataclass
class ParseResult:
    """Parsed spreadsheet dataframe plus structural metadata for validation & reconciliation."""

    df: pd.DataFrame
    sheet_found: bool
    sheet_name_used: str | None
    available_sheets: list[str]
    header_row_index: int | None
    original_columns: list[str] = field(default_factory=list)
    mapped_columns: dict[str, str] = field(default_factory=dict)
    excel_data_rows_seen: int = 0
    blank_rows_skipped: int = 0
    footer_rows_skipped: int = 0
    merged_ranges_unmerged: int = 0
    parse_error: str | None = None


def _clean_cell(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        return stripped if stripped != "" else None
    return value


def _is_footer_row(row_values: list[Any]) -> bool:
    non_empty = [v for v in row_values if v is not None and str(v).strip() != ""]
    if not non_empty:
        return False
    first = str(non_empty[0]).strip().lower().rstrip(":")
    if first in FOOTER_MARKERS:
        return True
    if first.startswith("total ") or first.startswith("grand total"):
        return True
    return False


def _detect_header_row(rows: list[list[Any]], contract: SchemaContract, max_scan: int = 20) -> int:
    """Locate the row index that best matches the contract's canonical headers & aliases."""
    lookup = contract.alias_lookup()
    anchor_norm = {normalize_header(a) for a in contract.header_anchor_columns}

    best_idx = 0
    best_score = -1
    scan_limit = min(len(rows), max_scan)

    for idx in range(scan_limit):
        normalized = [normalize_header(v) for v in rows[idx] if v is not None and str(v).strip() != ""]
        if not normalized:
            continue
        matched_cols = {lookup[val] for val in normalized if val in lookup}
        anchor_hits = sum(1 for val in normalized if val in anchor_norm or lookup.get(val) in anchor_norm)
        score = len(matched_cols) * 10 + anchor_hits * 20
        if score > best_score:
            best_score = score
            best_idx = idx

    return best_idx


def parse_messy_excel(file_path: Path, contract: SchemaContract) -> ParseResult:
    """Read an Excel file defensively and return structured dataframe + row accounting."""
    try:
        wb = openpyxl.load_workbook(file_path, data_only=True)
    except Exception as exc:
        return ParseResult(
            df=pd.DataFrame(),
            sheet_found=False,
            sheet_name_used=None,
            available_sheets=[],
            header_row_index=None,
            parse_error=f"Corrupted or unreadable workbook: {exc}",
        )

    available_sheets = list(wb.sheetnames)
    sheet_lookup = {s.strip().lower(): s for s in available_sheets}
    expected_key = contract.expected_sheet.strip().lower()

    if expected_key not in sheet_lookup:
        wb.close()
        return ParseResult(
            df=pd.DataFrame(),
            sheet_found=False,
            sheet_name_used=None,
            available_sheets=available_sheets,
            header_row_index=None,
            parse_error=(
                f"Expected sheet '{contract.expected_sheet}' not found. "
                f"Available sheets: {available_sheets}"
            ),
        )

    sheet_name = sheet_lookup[expected_key]
    ws = wb[sheet_name]

    # Unmerge merged cells (keep top-left value only for banners/headers; avoid duplicating values silently)
    merged_ranges = list(ws.merged_cells.ranges)
    merged_count = len(merged_ranges)
    for merged_range in merged_ranges:
        top_left_val = ws.cell(merged_range.min_row, merged_range.min_col).value
        ws.unmerge_cells(str(merged_range))
        ws.cell(merged_range.min_row, merged_range.min_col, value=top_left_val)

    all_rows: list[list[Any]] = []
    for row in ws.iter_rows(values_only=True):
        all_rows.append([_clean_cell(v) for v in row])
    wb.close()

    if not all_rows:
        return ParseResult(
            df=pd.DataFrame(),
            sheet_found=True,
            sheet_name_used=sheet_name,
            available_sheets=available_sheets,
            header_row_index=None,
            merged_ranges_unmerged=merged_count,
            parse_error="Worksheet is completely empty.",
        )

    header_idx = _detect_header_row(all_rows, contract)
    raw_headers = all_rows[header_idx]

    # Trim trailing empty header columns
    last_non_empty = -1
    for i, val in enumerate(raw_headers):
        if val is not None and str(val).strip() != "":
            last_non_empty = i

    if last_non_empty == -1:
        return ParseResult(
            df=pd.DataFrame(),
            sheet_found=True,
            sheet_name_used=sheet_name,
            available_sheets=available_sheets,
            header_row_index=header_idx,
            merged_ranges_unmerged=merged_count,
            parse_error="Detected header row contains no column names.",
        )

    trimmed_headers = [
        str(h).strip() if h is not None and str(h).strip() != "" else f"unnamed_col_{i}"
        for i, h in enumerate(raw_headers[: last_non_empty + 1])
    ]

    alias_lookup = contract.alias_lookup()
    mapped_columns: dict[str, str] = {}
    canonical_headers: list[str] = []
    seen_canonical: dict[str, int] = {}

    for original in trimmed_headers:
        norm = normalize_header(original)
        canonical = alias_lookup.get(norm, norm)
        if canonical in seen_canonical:
            seen_canonical[canonical] += 1
            unique_name = f"{canonical}__dup{seen_canonical[canonical]}"
        else:
            seen_canonical[canonical] = 0
            unique_name = canonical
        mapped_columns[original] = unique_name
        canonical_headers.append(unique_name)

    data_rows: list[list[Any]] = []
    source_row_nums: list[int] = []
    blank_skipped = 0
    footer_skipped = 0
    excel_rows_seen = 0

    for offset, raw_row in enumerate(all_rows[header_idx + 1 :]):
        excel_row_num = header_idx + 2 + offset  # 1-indexed Excel row number
        sliced = list(raw_row[: last_non_empty + 1])
        if len(sliced) < len(canonical_headers):
            sliced.extend([None] * (len(canonical_headers) - len(sliced)))

        excel_rows_seen += 1
        if all(v is None or str(v).strip() == "" for v in sliced):
            blank_skipped += 1
            continue
        if _is_footer_row(sliced):
            footer_skipped += 1
            continue

        data_rows.append(sliced)
        source_row_nums.append(excel_row_num)

    df = pd.DataFrame(data_rows, columns=canonical_headers)
    df["_row_num"] = source_row_nums

    return ParseResult(
        df=df,
        sheet_found=True,
        sheet_name_used=sheet_name,
        available_sheets=available_sheets,
        header_row_index=header_idx + 1,  # 1-indexed for human-readable audit logs
        original_columns=trimmed_headers,
        mapped_columns=mapped_columns,
        excel_data_rows_seen=excel_rows_seen,
        blank_rows_skipped=blank_skipped,
        footer_rows_skipped=footer_skipped,
        merged_ranges_unmerged=merged_count,
    )
