"""Reliability tests for SharePoint token refresh, download retries, truncation, and deletions."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import openpyxl
import pytest
import requests

from src.alerts.notifier import AlertNotifier
from src.config import load_contracts, load_settings
from src.ingestion.base import BaseSourceConnector, SourceFileMeta
from src.ingestion.sharepoint_client import SharePointGraphConnector
from src.pipeline import ingest_validate_load
from src.warehouse.duckdb_client import DuckDBWarehouse


def _make_connector(tmp_path: Path) -> SharePointGraphConnector:
    return SharePointGraphConnector(
        tenant_id="tenant-test",
        client_id="client-test",
        client_secret="secret-test",
        drive_id="drive-test",
        folder_path="Finance",
        staging_download_dir=tmp_path / "dl",
        max_retries=3,
    )


def _mock_resp(status_code: int, body: bytes = b"", headers: dict | None = None, json_data: dict | None = None):
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.json.return_value = json_data or {}
    resp.iter_content.return_value = [body] if body else []
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(f"HTTP {status_code}", response=resp)
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_token_refresh_retries_once_on_401(tmp_path: Path, monkeypatch) -> None:
    conn = _make_connector(tmp_path)
    tokens = iter(["expired-tok", "fresh-tok"])
    fake_app = MagicMock()
    fake_app.acquire_token_for_client.side_effect = lambda scopes: {
        "access_token": next(tokens),
        "expires_in": 3600,
    }
    monkeypatch.setattr("src.ingestion.sharepoint_client.msal.ConfidentialClientApplication", lambda *a, **kw: fake_app)

    responses = iter([
        _mock_resp(401),
        _mock_resp(200, json_data={"value": []}),
    ])
    auth_headers: list[str] = []

    def _fake_req(method, url, headers=None, **kw):
        auth_headers.append(headers["Authorization"])
        return next(responses)

    monkeypatch.setattr("src.ingestion.sharepoint_client.requests.request", _fake_req)
    assert conn.list_files() == []
    assert auth_headers == ["Bearer expired-tok", "Bearer fresh-tok"]


def test_download_retries_429_respects_retry_after_and_succeeds(tmp_path: Path, monkeypatch) -> None:
    sleeps: list[int] = []
    monkeypatch.setattr("src.ingestion.sharepoint_client.time.sleep", lambda s: sleeps.append(s))

    payload = b"excel-bytes-ok"
    responses = iter([
        _mock_resp(429, headers={"Retry-After": "1"}),
        _mock_resp(200, body=payload, headers={"Content-Length": str(len(payload))}),
    ])
    monkeypatch.setattr("src.ingestion.sharepoint_client.requests.get", lambda *a, **kw: next(responses))

    conn = _make_connector(tmp_path)
    dest = tmp_path / "dl" / "sales.xlsx"
    dest.parent.mkdir(parents=True, exist_ok=True)
    out = conn._download(
        "https://sp.example.com/dl",
        dest,
        filename="sales.xlsx",
        item_id="item-42",
        expected_size=len(payload),
    )
    assert out.read_bytes() == payload
    assert sleeps == [1]


def test_truncated_download_detected_cleaned_and_logs_item_id(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr("src.ingestion.sharepoint_client.time.sleep", lambda _s: None)
    monkeypatch.setattr(
        "src.ingestion.sharepoint_client.requests.get",
        lambda *a, **kw: _mock_resp(200, body=b"short", headers={"Content-Length": "5"}),
    )

    conn = _make_connector(tmp_path)
    dest = tmp_path / "dl" / "big_sales.xlsx"
    dest.parent.mkdir(parents=True, exist_ok=True)
    with pytest.raises(RuntimeError, match=r"filename=big_sales\.xlsx.*item_id=item-99"):
        conn._download(
            "https://sp.example.com/dl",
            dest,
            filename="big_sales.xlsx",
            item_id="item-99",
            expected_size=500,
        )
    assert not dest.exists()
    assert not dest.with_suffix(".xlsx.part").exists()


def test_deleted_and_renamed_source_files_logged_without_data_loss(tmp_path: Path, monkeypatch) -> None:
    incoming = tmp_path / "incoming"
    incoming.mkdir()
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Customers"
    ws.append(["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"])
    ws.append(["CUST-1001", "Alice", "alice@example.com", "Enterprise", "North", "UK", "2024-01-01", "Yes"])
    f1 = incoming / "customers_old.xlsx"
    wb.save(f1)

    settings = load_settings()
    settings.incoming_dir = incoming
    settings.quarantine_dir = tmp_path / "quarantine"
    settings.alerts_dir = tmp_path / "alerts"
    settings.warehouse_path = tmp_path / "wh.duckdb"
    contracts = load_contracts()
    warehouse = DuckDBWarehouse(settings.warehouse_path)
    notifier = AlertNotifier(settings.alerts_dir)

    class _StaticConn(BaseSourceConnector):
        def __init__(self, metas, mapping):
            self.metas = metas
            self.mapping = mapping

        def list_files(self):
            return self.metas

        def fetch_file(self, meta, destination_dir):
            return self.mapping[meta.filename]

    meta_old = SourceFileMeta(
        filename="customers_old.xlsx",
        source_uri="https://sp/customers_old.xlsx",
        size_bytes=f1.stat().st_size,
        modified_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
        item_id="sp-item-77",
        etag="etag-1",
    )
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: _StaticConn([meta_old], {"customers_old.xlsx": f1}))
    ingest_validate_load(settings, warehouse, contracts, notifier, "run_1")

    # Simulate rename: same item_id, new filename
    f2 = incoming / "customers_renamed.xlsx"
    wb.save(f2)
    meta_renamed = SourceFileMeta(
        filename="customers_renamed.xlsx",
        source_uri="https://sp/customers_renamed.xlsx",
        size_bytes=f2.stat().st_size,
        modified_at=datetime(2025, 1, 2, tzinfo=timezone.utc),
        item_id="sp-item-77",
        etag="etag-2",
    )
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: _StaticConn([meta_renamed], {"customers_renamed.xlsx": f2}))
    stats_rename = ingest_validate_load(settings, warehouse, contracts, notifier, "run_2")
    assert stats_rename["files_deleted_or_renamed"] == 1

    # Simulate deletion: empty source listing
    monkeypatch.setattr("src.pipeline.build_connector", lambda _s: _StaticConn([], {}))
    stats_del = ingest_validate_load(settings, warehouse, contracts, notifier, "run_3")
    assert stats_del["files_deleted_or_renamed"] == 1

    with warehouse.connect() as con:
        statuses = dict(
            con.execute(
                "SELECT filename || ':' || run_id, status FROM _meta.file_ingestion_log"
            ).fetchall()
        )
        raw_count = con.execute("SELECT COUNT(*) FROM raw.customers").fetchone()[0]
    assert statuses["customers_old.xlsx:run_2"] == "RENAMED_SOURCE"
    assert statuses["customers_renamed.xlsx:run_3"] == "DELETED_SOURCE"
    assert raw_count >= 1
