"""Unit and integration tests for Excel parsing, validation, quarantine, idempotency, and QA."""

from __future__ import annotations

from pathlib import Path

import openpyxl

from src.alerts.notifier import AlertNotifier
from src.config import load_contracts, load_settings, match_contract
from src.ingestion.excel_parser import parse_messy_excel
from src.pipeline import ingest_validate_load
from src.validation.validator import quarantine_file, validate_parsed_file
from src.warehouse.duckdb_client import DuckDBWarehouse


def _make_workbook(path: Path, sheet_name: str, rows: list[list], merge_banner: bool = False) -> Path:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet_name
    for r_idx, row in enumerate(rows, start=1):
        for c_idx, val in enumerate(row, start=1):
            ws.cell(row=r_idx, column=c_idx, value=val)
    if merge_banner:
        ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=len(rows[2]))
    wb.save(path)
    return path


def test_parse_messy_excel_shifted_header_aliases_and_footer(tmp_path: Path) -> None:
    contracts = load_contracts()
    sales_contract = match_contract("sales_2025_01.xlsx", contracts)
    assert sales_contract is not None

    file_path = _make_workbook(
        tmp_path / "sales_2025_01.xlsx",
        "Sales",
        [
            ["Regional Sales Report", None, None, None, None, None, None, None, None, None],
            [None] * 10,
            ["TXN ID", "Sale Date", "Cust ID", "SKU", "Territory", "QTY", "Selling Price", "Discount %", "Sales Channel", "Status"],
            ["TXN-1", "2025-01-10", "CUST-1001", "PROD-101", " north ", 3, "$12.50", 0.1, "Online", "Paid"],
            [None] * 10,
            ["TXN-2", "11-01-2025", "CUST-1002", "PROD-102", "East", 2, 8.00, 0.0, "Retail", "Paid"],
            ["TOTAL", None, None, None, None, 5, None, None, None, None],
        ],
        merge_banner=True,
    )

    result = parse_messy_excel(file_path, sales_contract)
    assert result.sheet_found is True
    assert result.header_row_index == 3
    assert result.merged_ranges_unmerged == 1
    assert result.blank_rows_skipped == 1
    assert result.footer_rows_skipped == 1
    assert len(result.df) == 2
    assert "transaction_id" in result.df.columns
    assert "unit_price" in result.df.columns
    assert result.df.iloc[0]["store_region"] == "north"


def test_missing_required_column_triggers_quarantine(tmp_path: Path) -> None:
    contracts = load_contracts()
    sales_contract = match_contract("sales_bad.xlsx", contracts)
    assert sales_contract is not None

    file_path = _make_workbook(
        tmp_path / "sales_bad.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "channel", "payment_status"],
            ["TXN-1", "2025-01-01", "CUST-1001", "PROD-101", "North", 1, "Online", "Paid"],
        ],
    )

    parsed = parse_messy_excel(file_path, sales_contract)
    report = validate_parsed_file(file_path.name, parsed, sales_contract)
    assert report.passed is False
    assert "unit_price" in report.missing_columns

    q_path = quarantine_file(file_path, tmp_path / "quarantine", "run_test", report)
    assert q_path.exists()
    assert (q_path.parent / f"{file_path.name}.rejection.json").exists()


def test_missing_sheet_triggers_quarantine(tmp_path: Path) -> None:
    contracts = load_contracts()
    sales_contract = match_contract("sales_wrong_sheet.xlsx", contracts)
    assert sales_contract is not None

    file_path = _make_workbook(
        tmp_path / "sales_wrong_sheet.xlsx",
        "UnexpectedSheet",
        [["transaction_id", "unit_price"], ["TXN-1", 10.0]],
    )

    parsed = parse_messy_excel(file_path, sales_contract)
    report = validate_parsed_file(file_path.name, parsed, sales_contract)
    assert report.passed is False
    assert any(i.code == "MISSING_SHEET" for i in report.issues)


def test_change_detection_and_idempotency(tmp_path: Path) -> None:
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    _make_workbook(
        incoming / "customers_test.xlsx",
        "Customers",
        [
            ["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"],
            ["CUST-1001", "Alice Smith", "alice@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"],
            ["CUST-1002", "Bob Jones", "bob@example.com", "SMB", "South", "USA", "2024-02-01", "Yes"],
        ],
    )

    settings = load_settings()
    settings.incoming_dir = incoming
    settings.quarantine_dir = tmp_path / "quarantine"
    settings.alerts_dir = tmp_path / "alerts"
    settings.warehouse_path = tmp_path / "test.duckdb"

    contracts = load_contracts()
    warehouse = DuckDBWarehouse(settings.warehouse_path)
    notifier = AlertNotifier(settings.alerts_dir)

    stats1 = ingest_validate_load(settings, warehouse, contracts, notifier, "run_1")
    assert stats1["files_loaded"] == 1
    assert stats1["files_skipped_unchanged"] == 0
    assert stats1["total_raw_rows_loaded"] == 2

    # Second run without modifying file should skip unchanged and produce zero duplicates
    stats2 = ingest_validate_load(settings, warehouse, contracts, notifier, "run_2")
    assert stats2["files_loaded"] == 0
    assert stats2["files_skipped_unchanged"] == 1

    with warehouse.connect() as con:
        count = con.execute("SELECT COUNT(*) FROM raw.customers").fetchone()[0]
    assert count == 2
