"""Independent unit & failure-isolation tests covering data quirks, rollback, and SharePoint errors."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import openpyxl
import pandas as pd
import pytest
import requests

from src.alerts.notifier import AlertNotifier
from src.config import load_contracts, load_settings, match_contract
from src.ingestion.base import SourceFileMeta
from src.ingestion.excel_parser import parse_messy_excel
from src.ingestion.sharepoint_client import SharePointGraphConnector
from src.pipeline import ingest_validate_load
from src.validation.validator import (
    _can_parse_value,
    _strip_numeric_formatting,
    validate_parsed_file,
)
from src.warehouse.duckdb_client import DuckDBWarehouse


def _make_xlsx(path: Path, sheet: str, rows: list[list]) -> Path:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = sheet
    for row in rows:
        ws.append(row)
    wb.save(path)
    return path


def _setup_sandbox(tmp_path: Path):
    incoming = tmp_path / "incoming"
    incoming.mkdir(exist_ok=True)
    settings = load_settings()
    settings.incoming_dir = incoming
    settings.quarantine_dir = tmp_path / "quarantine"
    settings.alerts_dir = tmp_path / "alerts"
    settings.warehouse_path = tmp_path / "wh.duckdb"
    contracts = load_contracts()
    warehouse = DuckDBWarehouse(settings.warehouse_path)
    notifier = AlertNotifier(settings.alerts_dir)
    return incoming, settings, contracts, warehouse, notifier


# ---------------------------------------------------------------------------
# 1. Currency conversion and invalid amounts
# ---------------------------------------------------------------------------
def test_currency_conversion_and_invalid_amounts(tmp_path: Path) -> None:
    assert _strip_numeric_formatting("$1,234.50") == "1234.50"
    assert _strip_numeric_formatting("€99.90") == "99.90"
    assert _strip_numeric_formatting("£45.00") == "45.00"
    assert pytest.approx(float(_strip_numeric_formatting("15%"))) == 0.15

    assert _can_parse_value("$1,234.50", "float") is True
    assert _can_parse_value("€99.90", "float") is True
    assert _can_parse_value("TBD", "float") is False
    assert _can_parse_value("abc-123", "float") is False
    assert _can_parse_value("12.5", "integer") is False
    assert _can_parse_value("12.0", "integer") is True

    # Workbook with >20% unparseable prices triggers ERROR quarantine
    contracts = load_contracts()
    sales_contract = match_contract("sales_bad_prices.xlsx", contracts)
    assert sales_contract is not None
    bad_file = _make_xlsx(
        tmp_path / "sales_bad_prices.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "unit_price", "channel", "payment_status"],
            ["TXN-1", "2025-01-01", "CUST-1001", "PROD-101", "North", 2, "TBD", "Online", "Paid"],
            ["TXN-2", "2025-01-02", "CUST-1001", "PROD-101", "North", 2, "INVALID", "Online", "Paid"],
            ["TXN-3", "2025-01-03", "CUST-1001", "PROD-101", "North", 2, "$25.00", "Online", "Paid"],
        ],
    )
    report = validate_parsed_file(bad_file.name, parse_messy_excel(bad_file, sales_contract), sales_contract)
    assert report.passed is False
    assert any(i.code == "INVALID_DATA_TYPE" and i.column == "unit_price" for i in report.issues)


# ---------------------------------------------------------------------------
# 2. Date-format variations
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "raw_date,expected_valid",
    [
        ("2025-01-15", True),
        ("15/01/2025", True),
        ("15-01-2025", True),
        (datetime(2025, 1, 15), True),
        ("not-a-date", False),
        ("2025-99-99", False),
    ],
)
def test_date_format_variations(raw_date, expected_valid: bool) -> None:
    assert _can_parse_value(raw_date, "date") is expected_valid


# ---------------------------------------------------------------------------
# 3. Duplicate primary keys (must warn without corrupting previously loaded file)
# ---------------------------------------------------------------------------
def test_duplicate_primary_keys_detected_without_corrupting_existing(tmp_path: Path) -> None:
    incoming, settings, contracts, warehouse, notifier = _setup_sandbox(tmp_path)
    _make_xlsx(
        incoming / "customers_good.xlsx",
        "Customers",
        [
            ["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"],
            ["CUST-1001", "Alice Smith", "alice@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"],
        ],
    )
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_1")

    _make_xlsx(
        incoming / "customers_dups.xlsx",
        "Customers",
        [
            ["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"],
            ["CUST-2001", "Bob One", "bob1@example.com", "SMB", "South", "USA", "2024-02-01", "Yes"],
            ["CUST-2001", "Bob Dup", "bob2@example.com", "SMB", "South", "USA", "2024-02-02", "Yes"],
        ],
    )
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_2")

    with warehouse.connect() as con:
        good_rows = con.execute(
            "SELECT customer_id, customer_name FROM raw.customers WHERE _source_file = 'customers_good.xlsx'"
        ).fetchall()
        dup_issue = con.execute(
            "SELECT duplicate_pk_rows FROM qa.file_checks WHERE filename = 'customers_dups.xlsx'"
        ).fetchone()[0]
    assert good_rows == [("CUST-1001", "Alice Smith")]
    assert dup_issue == 1


# ---------------------------------------------------------------------------
# 4. Missing foreign keys (referential check catches orphan without altering raw masters)
# ---------------------------------------------------------------------------
def test_missing_foreign_keys_do_not_corrupt_dimensions(tmp_path: Path) -> None:
    incoming, settings, contracts, warehouse, notifier = _setup_sandbox(tmp_path)
    _make_xlsx(
        incoming / "customers_m.xlsx",
        "Customers",
        [
            ["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"],
            ["CUST-1001", "Alice", "alice@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"],
        ],
    )
    _make_xlsx(
        incoming / "products_m.xlsx",
        "Products",
        [
            ["product_id", "product_name", "category", "subcategory", "unit_cost", "list_price", "supplier", "is_discontinued"],
            ["PROD-101", "Sparkling Water", "Beverages", "Water", 1.5, 3.0, "PureSource", "No"],
        ],
    )
    _make_xlsx(
        incoming / "sales_orphan.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "unit_price", "channel", "payment_status"],
            ["TXN-1", "2025-01-10", "CUST-1001", "PROD-101", "North", 2, 3.0, "Online", "Paid"],
            ["TXN-2", "2025-01-11", "CUST-9999", "PROD-999", "North", 1, 3.0, "Online", "Paid"],
        ],
    )
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_fk")

    with warehouse.connect() as con:
        orphans = con.execute(
            """
            SELECT s.transaction_id
            FROM raw.sales_transactions s
            LEFT JOIN raw.customers c ON s.customer_id = c.customer_id
            LEFT JOIN raw.products p ON s.product_id = p.product_id
            WHERE c.customer_id IS NULL OR p.product_id IS NULL
            """
        ).fetchall()
        cust_count = con.execute("SELECT COUNT(*) FROM raw.customers").fetchone()[0]
    assert orphans == [("TXN-2",)]
    assert cust_count == 1


# ---------------------------------------------------------------------------
# 5. Schema changes: missing, extra, renamed (alias & unknown), missing sheet
# ---------------------------------------------------------------------------
def test_schema_changes_preserve_previously_loaded_data(tmp_path: Path) -> None:
    incoming, settings, contracts, warehouse, notifier = _setup_sandbox(tmp_path)
    # Seed valid baseline file
    _make_xlsx(
        incoming / "sales_baseline.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "unit_price", "channel", "payment_status"],
            ["TXN-BASE", "2025-01-01", "CUST-1001", "PROD-101", "North", 5, 10.0, "Online", "Paid"],
        ],
    )
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_base")

    # Missing required column -> quarantined
    _make_xlsx(
        incoming / "sales_missing.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "channel", "payment_status"],
            ["TXN-M", "2025-01-02", "CUST-1001", "PROD-101", "North", 1, "Online", "Paid"],
        ],
    )
    # Renamed column not in aliases -> treated as missing required column -> quarantined
    _make_xlsx(
        incoming / "sales_unknown_rename.xlsx",
        "Sales",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "mystery_cost_col", "channel", "payment_status"],
            ["TXN-R", "2025-01-03", "CUST-1001", "PROD-101", "North", 1, 9.0, "Online", "Paid"],
        ],
    )
    # Missing sheet -> quarantined
    _make_xlsx(
        incoming / "sales_wrong_tab.xlsx",
        "OldSalesTab",
        [
            ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "unit_price", "channel", "payment_status"],
            ["TXN-S", "2025-01-04", "CUST-1001", "PROD-101", "North", 1, 9.0, "Online", "Paid"],
        ],
    )
    # Extra unexpected column + known alias ("QTY") -> accepted with schema drift WARNING
    _make_xlsx(
        incoming / "sales_extra_and_alias.xlsx",
        "Sales",
        [
            ["TXN ID", "Sale Date", "Cust ID", "SKU", "Territory", "QTY", "Selling Price", "Sales Channel", "Status", "promo_note"],
            ["TXN-EX", "2025-01-05", "CUST-1001", "PROD-101", "East", 2, 12.0, "Retail", "Paid", "WINTER"],
        ],
    )

    stats = ingest_validate_load(settings, warehouse, contracts, notifier, "run_drift")
    assert stats["files_quarantined"] == 3
    assert stats["files_loaded"] == 1

    with warehouse.connect() as con:
        txns = sorted(r[0] for r in con.execute("SELECT transaction_id FROM raw.sales_transactions").fetchall())
        extra_issues = con.execute(
            "SELECT issues_json FROM qa.file_checks WHERE filename = 'sales_extra_and_alias.xlsx'"
        ).fetchone()[0]
    assert txns == ["TXN-BASE", "TXN-EX"]
    assert "SCHEMA_DRIFT_EXTRA_COLUMNS" in extra_issues


# ---------------------------------------------------------------------------
# 6. Partial failure during database load rolls back cleanly
# ---------------------------------------------------------------------------
def test_partial_db_load_failure_rolls_back_preserving_existing_rows(tmp_path: Path, monkeypatch) -> None:
    _, settings, contracts, warehouse, _ = _setup_sandbox(tmp_path)
    cust_contract = match_contract("customers_a.xlsx", contracts)
    assert cust_contract is not None

    meta_good = SourceFileMeta(
        filename="customers_a.xlsx",
        source_uri="local://customers_a.xlsx",
        size_bytes=100,
        modified_at=datetime.now(timezone.utc),
        content_hash="hash_v1",
    )
    df_good = pd.DataFrame(
        [
            {
                "customer_id": "CUST-1001",
                "customer_name": "Original Good",
                "email": "good@example.com",
                "segment": "Enterprise",
                "region": "North",
                "country": "UK",
                "signup_date": "2024-01-01",
                "is_active": "Yes",
                "_row_num": 2,
            }
        ]
    )
    warehouse.load_raw_dataframe(df_good, cust_contract, meta_good, "run_ok")

    # Simulate failure right after DELETE inside the transaction by monkeypatching connect()
    real_connect = warehouse.connect

    class _FailingConnProxy:
        def __init__(self, inner):
            self._inner = inner

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return self._inner.__exit__(*args)

        def execute(self, sql: str, *args, **kwargs):
            if sql.strip().upper().startswith("INSERT INTO RAW.CUSTOMERS"):
                raise RuntimeError("Simulated mid-load warehouse failure")
            return self._inner.execute(sql, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self._inner, name)

    monkeypatch.setattr(warehouse, "connect", lambda: _FailingConnProxy(real_connect()))

    df_bad = df_good.copy()
    df_bad["customer_name"] = "Corrupted Partial Update"
    with pytest.raises(RuntimeError, match="Simulated mid-load warehouse failure"):
        warehouse.load_raw_dataframe(df_bad, cust_contract, meta_good, "run_fail")

    # Restore real connect and confirm original row was completely preserved by ROLLBACK
    monkeypatch.setattr(warehouse, "connect", real_connect)
    with warehouse.connect() as con:
        rows = con.execute("SELECT customer_id, customer_name FROM raw.customers").fetchall()
    assert rows == [("CUST-1001", "Original Good")]


# ---------------------------------------------------------------------------
# 7. SharePoint auth failure, 401/403/429/5xx, and timeouts (mocked HTTP)
# ---------------------------------------------------------------------------
def _make_sp_connector(tmp_path: Path) -> SharePointGraphConnector:
    return SharePointGraphConnector(
        tenant_id="tenant-test",
        client_id="client-test",
        client_secret="secret-test",
        site_id="site-test",
        drive_id="drive-test",
        folder_path="Finance",
        staging_download_dir=tmp_path / "dl",
        max_retries=2,
    )


def _mock_response(status_code: int, json_data: dict | None = None, headers: dict | None = None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.json.return_value = json_data or {}
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}", response=resp)
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_sharepoint_auth_failure_raises_cleanly(tmp_path: Path, monkeypatch) -> None:
    fake_msal_app = MagicMock()
    fake_msal_app.acquire_token_for_client.return_value = {
        "error": "invalid_client",
        "error_description": "Invalid client secret provided.",
    }
    monkeypatch.setattr("src.ingestion.sharepoint_client.msal.ConfidentialClientApplication", lambda *a, **kw: fake_msal_app)

    conn = _make_sp_connector(tmp_path)
    with pytest.raises(RuntimeError, match="Invalid client secret"):
        conn.list_files()


@pytest.mark.parametrize("status_code", [401, 403, 429, 500, 503])
def test_sharepoint_http_error_codes_handled_without_data_loss(tmp_path: Path, monkeypatch, status_code: int) -> None:
    incoming, settings, contracts, warehouse, notifier = _setup_sandbox(tmp_path)
    # Seed warehouse with valid data first
    _make_xlsx(
        incoming / "customers_safe.xlsx",
        "Customers",
        [
            ["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"],
            ["CUST-1001", "Safe Customer", "safe@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"],
        ],
    )
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_safe")

    monkeypatch.setattr("src.ingestion.sharepoint_client.time.sleep", lambda _s: None)
    conn = _make_sp_connector(tmp_path)
    monkeypatch.setattr(conn, "_get_token", lambda force_refresh=False: "fake-token")
    monkeypatch.setattr(
        "src.ingestion.sharepoint_client.requests.request",
        lambda *a, **kw: _mock_response(status_code, headers={"Retry-After": "0"}),
    )

    with pytest.raises(RuntimeError):
        conn.list_files()

    # Confirm existing warehouse data untouched
    with warehouse.connect() as con:
        rows = con.execute("SELECT customer_id, customer_name FROM raw.customers").fetchall()
    assert rows == [("CUST-1001", "Safe Customer")]


def test_sharepoint_timeout_retries_and_raises(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("src.ingestion.sharepoint_client.time.sleep", lambda _s: None)
    conn = _make_sp_connector(tmp_path)
    monkeypatch.setattr(conn, "_get_token", lambda force_refresh=False: "fake-token")

    calls = {"count": 0}

    def _timeout(*args, **kwargs):
        calls["count"] += 1
        raise requests.Timeout("Graph API timed out")

    monkeypatch.setattr("src.ingestion.sharepoint_client.requests.request", _timeout)
    with pytest.raises(RuntimeError, match="Graph API timed out"):
        conn.list_files()
    assert calls["count"] == 2
