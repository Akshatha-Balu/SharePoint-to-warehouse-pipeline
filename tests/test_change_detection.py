"""Tests for metadata-first SharePoint & local change detection (Task 1)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import openpyxl

from src.alerts.notifier import AlertNotifier
from src.config import load_contracts, load_settings
from src.ingestion.base import BaseSourceConnector, SourceFileMeta
from src.pipeline import ingest_validate_load
from src.warehouse.duckdb_client import DuckDBWarehouse


def _write_customers(path: Path, name: str = "Alice Smith") -> Path:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Customers"
    ws.append(["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"])
    ws.append(["CUST-1001", name, "alice@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"])
    wb.save(path)
    return path


class _CountingConnector(BaseSourceConnector):
    """Fake connector counting how many times fetch_file() (download) is called."""

    def __init__(self, metas: list[SourceFileMeta], files_by_name: dict[str, Path]) -> None:
        self.metas = metas
        self.files_by_name = files_by_name
        self.fetch_calls: list[str] = []

    def list_files(self) -> list[SourceFileMeta]:
        return self.metas

    def fetch_file(self, meta: SourceFileMeta, destination_dir: Path) -> Path:
        self.fetch_calls.append(meta.filename)
        return self.files_by_name[meta.filename]


def test_metadata_match_skips_download_and_hash_confirms_content(tmp_path: Path, monkeypatch) -> None:
    src_file = _write_customers(tmp_path / "customers_sp.xlsx")
    now = datetime(2025, 1, 10, 12, 0, tzinfo=timezone.utc)

    settings = load_settings()
    settings.incoming_dir = tmp_path / "incoming"
    settings.quarantine_dir = tmp_path / "quarantine"
    settings.alerts_dir = tmp_path / "alerts"
    settings.warehouse_path = tmp_path / "wh.duckdb"
    contracts = load_contracts()
    warehouse = DuckDBWarehouse(settings.warehouse_path)
    notifier = AlertNotifier(settings.alerts_dir)

    meta_v1 = SourceFileMeta(
        filename="customers_sp.xlsx",
        source_uri="https://sp.example.com/customers_sp.xlsx",
        size_bytes=src_file.stat().st_size,
        modified_at=now,
        item_id="item-001",
        etag='"{abc-123},1"',
        ctag='"c:1"',
        download_url="https://sp.example.com/dl/1",
    )
    conn_v1 = _CountingConnector([meta_v1], {"customers_sp.xlsx": src_file})
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: conn_v1)

    # Run 1: new file -> must download and load
    s1 = ingest_validate_load(settings, warehouse, contracts, notifier, "run_1")
    assert s1["files_downloaded"] == 1
    assert s1["files_confirmed_changed"] == 1
    assert s1["files_loaded"] == 1
    assert conn_v1.fetch_calls == ["customers_sp.xlsx"]

    # Run 2: same eTag/cTag -> MUST NOT call fetch_file() (zero downloads!)
    conn_v2 = _CountingConnector([meta_v1], {"customers_sp.xlsx": src_file})
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: conn_v2)
    s2 = ingest_validate_load(settings, warehouse, contracts, notifier, "run_2")
    assert s2["files_downloaded"] == 0
    assert s2["files_skipped_metadata"] == 1
    assert s2["files_loaded"] == 0
    assert conn_v2.fetch_calls == []

    # Run 3: eTag drifted (metadata touched) but bytes unchanged -> downloads once, SHA-256 skips load
    meta_v3 = SourceFileMeta(
        filename="customers_sp.xlsx",
        source_uri="https://sp.example.com/customers_sp.xlsx",
        size_bytes=src_file.stat().st_size,
        modified_at=datetime(2025, 1, 11, 12, 0, tzinfo=timezone.utc),
        item_id="item-001",
        etag='"{abc-123},2"',
        ctag='"c:2"',
        download_url="https://sp.example.com/dl/2",
    )
    conn_v3 = _CountingConnector([meta_v3], {"customers_sp.xlsx": src_file})
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: conn_v3)
    s3 = ingest_validate_load(settings, warehouse, contracts, notifier, "run_3")
    assert s3["files_downloaded"] == 1
    assert s3["files_skipped_hash"] == 1
    assert s3["files_confirmed_changed"] == 0
    assert s3["files_loaded"] == 0

    with warehouse.connect() as con:
        count = con.execute("SELECT COUNT(*) FROM raw.customers").fetchone()[0]
        stored = con.execute(
            "SELECT item_id, etag, ctag FROM _meta.file_ingestion_log WHERE run_id = 'run_1'"
        ).fetchone()
    assert count == 1
    assert stored == ("item-001", '"{abc-123},1"', '"c:1"')
