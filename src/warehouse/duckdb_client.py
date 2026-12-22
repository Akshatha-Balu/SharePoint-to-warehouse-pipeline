"""DuckDB warehouse manager with metadata tables and idempotent per-file loading."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

from src.config import SchemaContract
from src.ingestion.base import SourceFileMeta


class DuckDBWarehouse:
    """Lightweight analytical warehouse (swappable with Snowflake via dbt profile)."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize_schemas()

    def connect(self) -> duckdb.DuckDBPyConnection:
        return duckdb.connect(str(self.db_path))

    def initialize_schemas(self) -> None:
        with self.connect() as con:
            for schema in ("_meta", "raw", "staging", "marts", "qa"):
                con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS _meta.file_ingestion_log (
                    filename VARCHAR,
                    dataset VARCHAR,
                    source_uri VARCHAR,
                    item_id VARCHAR,
                    etag VARCHAR,
                    ctag VARCHAR,
                    file_hash VARCHAR,
                    size_bytes BIGINT,
                    modified_at TIMESTAMP,
                    status VARCHAR,
                    run_id VARCHAR,
                    header_row_index INTEGER,
                    excel_rows_seen INTEGER,
                    blank_rows_skipped INTEGER,
                    footer_rows_skipped INTEGER,
                    raw_rows_loaded INTEGER,
                    merged_ranges_unmerged INTEGER,
                    error_count INTEGER,
                    warning_count INTEGER,
                    quarantine_reason VARCHAR,
                    quarantined_path VARCHAR,
                    processed_at TIMESTAMP,
                    PRIMARY KEY (filename, run_id)
                )
                """
            )
            # Safe migration for existing DuckDB databases created before metadata columns existed
            for col_name in ("item_id", "etag", "ctag"):
                con.execute(
                    f"ALTER TABLE _meta.file_ingestion_log ADD COLUMN IF NOT EXISTS {col_name} VARCHAR"
                )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.pipeline_runs (
                    run_id VARCHAR PRIMARY KEY,
                    source_mode VARCHAR,
                    started_at TIMESTAMP,
                    finished_at TIMESTAMP,
                    duration_seconds DOUBLE,
                    status VARCHAR,
                    files_discovered INTEGER,
                    files_loaded INTEGER,
                    files_skipped_unchanged INTEGER,
                    files_quarantined INTEGER,
                    files_unmatched INTEGER,
                    total_raw_rows_loaded INTEGER,
                    dbt_tests_passed INTEGER,
                    dbt_tests_failed INTEGER,
                    overall_dq_score DOUBLE,
                    reconciliation_passed BOOLEAN,
                    injected_errors_total INTEGER,
                    injected_errors_caught INTEGER
                )
                """
            )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.file_checks (
                    run_id VARCHAR,
                    filename VARCHAR,
                    dataset VARCHAR,
                    passed BOOLEAN,
                    row_count INTEGER,
                    overall_null_rate DOUBLE,
                    duplicate_pk_rows INTEGER,
                    error_count INTEGER,
                    warning_count INTEGER,
                    quarantine_reason VARCHAR,
                    issues_json VARCHAR,
                    checked_at TIMESTAMP
                )
                """
            )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.reconciliation_results (
                    run_id VARCHAR,
                    check_name VARCHAR,
                    layer_pair VARCHAR,
                    dataset VARCHAR,
                    source_value DOUBLE,
                    target_value DOUBLE,
                    difference DOUBLE,
                    tolerance DOUBLE,
                    passed BOOLEAN,
                    details VARCHAR,
                    checked_at TIMESTAMP
                )
                """
            )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.dq_scores (
                    run_id VARCHAR,
                    dataset VARCHAR,
                    total_rows INTEGER,
                    completeness_score DOUBLE,
                    uniqueness_score DOUBLE,
                    validity_score DOUBLE,
                    referential_integrity_score DOUBLE,
                    overall_score DOUBLE,
                    calculated_at TIMESTAMP
                )
                """
            )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.error_detection_summary (
                    run_id VARCHAR,
                    error_id VARCHAR,
                    error_type VARCHAR,
                    target_file VARCHAR,
                    expected_layer VARCHAR,
                    description VARCHAR,
                    detected BOOLEAN,
                    detection_mechanism VARCHAR,
                    checked_at TIMESTAMP
                )
                """
            )

            con.execute(
                """
                CREATE TABLE IF NOT EXISTS qa.pipeline_steps (
                    run_id VARCHAR,
                    step_order INTEGER,
                    step_name VARCHAR,
                    status VARCHAR,
                    duration_seconds DOUBLE,
                    retries INTEGER,
                    error_message VARCHAR,
                    details VARCHAR,
                    started_at TIMESTAMP,
                    finished_at TIMESTAMP,
                    PRIMARY KEY (run_id, step_order)
                )
                """
            )

    def get_last_file_metadata(
        self,
        filename: str,
        statuses: tuple[str, ...] = (
            "LOADED",
            "QUARANTINED",
            "SKIPPED_UNCHANGED",
            "SKIPPED_KNOWN_QUARANTINED",
        ),
    ) -> dict[str, Any] | None:
        """Return latest stored metadata (item_id, etag, ctag, modified_at, size_bytes, file_hash, status)."""
        placeholders = ", ".join("?" for _ in statuses)
        with self.connect() as con:
            row = con.execute(
                f"""
                SELECT item_id, etag, ctag, modified_at, size_bytes, file_hash, status, dataset, source_uri
                FROM _meta.file_ingestion_log
                WHERE filename = ? AND status IN ({placeholders})
                ORDER BY processed_at DESC
                LIMIT 1
                """,
                [filename, *statuses],
            ).fetchone()
        if not row:
            return None
        return {
            "item_id": row[0],
            "etag": row[1],
            "ctag": row[2],
            "modified_at": row[3],
            "size_bytes": row[4],
            "file_hash": row[5],
            "status": row[6],
            "dataset": row[7],
            "source_uri": row[8],
        }

    def get_last_loaded_hash(self, filename: str) -> str | None:
        """Return the latest successfully loaded SHA-256 hash for change detection."""
        meta = self.get_last_file_metadata(filename, statuses=("LOADED",))
        return meta["file_hash"] if meta else None

    def get_last_quarantined_hash(self, filename: str) -> str | None:
        meta = self.get_last_file_metadata(filename, statuses=("QUARANTINED",))
        return meta["file_hash"] if meta else None

    def get_known_active_files(self) -> list[dict[str, Any]]:
        """Return latest record per filename whose last state was LOADED or QUARANTINED."""
        with self.connect() as con:
            rows = con.execute(
                """
                SELECT filename, dataset, source_uri, item_id, etag, ctag, file_hash,
                       size_bytes, modified_at, status
                FROM _meta.file_ingestion_log
                QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
                """
            ).fetchall()
        active: list[dict[str, Any]] = []
        for r in rows:
            if r[9] in ("LOADED", "QUARANTINED"):
                active.append(
                    {
                        "filename": r[0],
                        "dataset": r[1],
                        "source_uri": r[2],
                        "item_id": r[3],
                        "etag": r[4],
                        "ctag": r[5],
                        "file_hash": r[6],
                        "size_bytes": r[7],
                        "modified_at": r[8],
                        "status": r[9],
                    }
                )
        return active

    def load_raw_dataframe(
        self,
        df: pd.DataFrame,
        contract: SchemaContract,
        meta: SourceFileMeta,
        run_id: str,
    ) -> int:
        """Idempotently load validated raw rows into DuckDB (atomic delete-and-insert per file).

        All values are stored as VARCHAR in the raw layer to preserve source fidelity
        (prevent silent type coercion / data loss). Typing and cleaning occur in dbt staging.
        """
        canonical_cols = [c.name for c in contract.columns]
        load_df = pd.DataFrame()
        for col in canonical_cols:
            if col in df.columns:
                load_df[col] = df[col].apply(
                    lambda v: None if (v is None or (isinstance(v, float) and pd.isna(v))) else str(v)
                )
            else:
                load_df[col] = None

        load_df["_source_file"] = meta.filename
        load_df["_file_hash"] = meta.content_hash
        load_df["_run_id"] = run_id
        load_df["_row_num"] = df["_row_num"].astype(int) if "_row_num" in df.columns else range(1, len(df) + 1)
        load_df["_ingested_at"] = datetime.now(timezone.utc).isoformat()

        table_name = contract.target_raw_table
        with self.connect() as con:
            con.register("_incoming_raw_df", load_df)
            exists = con.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = ? AND table_name = ?
                """,
                table_name.split("."),
            ).fetchone()[0]

            con.execute("BEGIN TRANSACTION")
            try:
                if not exists:
                    con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM _incoming_raw_df")
                else:
                    # Idempotency: replace only rows originating from this exact source filename
                    con.execute(f"DELETE FROM {table_name} WHERE _source_file = ?", [meta.filename])
                    con.execute(f"INSERT INTO {table_name} SELECT * FROM _incoming_raw_df")
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise
            finally:
                con.unregister("_incoming_raw_df")

        return len(load_df)

    def ensure_raw_table_exists(self, contract: SchemaContract) -> None:
        """Create empty raw table with contract columns if no valid files were loaded yet."""
        table_name = contract.target_raw_table
        col_defs = [f'"{c.name}" VARCHAR' for c in contract.columns]
        col_defs.extend(
            [
                '"_source_file" VARCHAR',
                '"_file_hash" VARCHAR',
                '"_run_id" VARCHAR',
                '"_row_num" INTEGER',
                '"_ingested_at" VARCHAR',
            ]
        )
        with self.connect() as con:
            con.execute(f"CREATE TABLE IF NOT EXISTS {table_name} ({', '.join(col_defs)})")

    def log_file_ingestion(self, record: dict[str, Any]) -> None:
        with self.connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO _meta.file_ingestion_log (
                    filename, dataset, source_uri, item_id, etag, ctag, file_hash,
                    size_bytes, modified_at, status, run_id, header_row_index,
                    excel_rows_seen, blank_rows_skipped, footer_rows_skipped,
                    raw_rows_loaded, merged_ranges_unmerged, error_count,
                    warning_count, quarantine_reason, quarantined_path, processed_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                [
                    record["filename"],
                    record["dataset"],
                    record["source_uri"],
                    record.get("item_id"),
                    record.get("etag"),
                    record.get("ctag"),
                    record.get("file_hash"),
                    record.get("size_bytes"),
                    record.get("modified_at"),
                    record["status"],
                    record["run_id"],
                    record.get("header_row_index"),
                    record.get("excel_rows_seen", 0),
                    record.get("blank_rows_skipped", 0),
                    record.get("footer_rows_skipped", 0),
                    record.get("raw_rows_loaded", 0),
                    record.get("merged_ranges_unmerged", 0),
                    record.get("error_count", 0),
                    record.get("warning_count", 0),
                    record.get("quarantine_reason"),
                    record.get("quarantined_path"),
                    datetime.now(timezone.utc),
                ],
            )

    def log_file_check(self, run_id: str, report_dict: dict[str, Any]) -> None:
        with self.connect() as con:
            con.execute(
                """
                INSERT INTO qa.file_checks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    run_id,
                    report_dict["filename"],
                    report_dict["dataset"],
                    report_dict["passed"],
                    report_dict["row_count"],
                    report_dict["overall_null_rate"],
                    report_dict["duplicate_pk_rows"],
                    report_dict["error_count"],
                    report_dict["warning_count"],
                    report_dict.get("quarantine_reason"),
                    json.dumps(report_dict.get("issues", [])),
                    datetime.now(timezone.utc),
                ],
            )

    def log_pipeline_run(self, summary: dict[str, Any]) -> None:
        with self.connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO qa.pipeline_runs VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                [
                    summary["run_id"],
                    summary["source_mode"],
                    summary["started_at"],
                    summary["finished_at"],
                    summary["duration_seconds"],
                    summary["status"],
                    summary["files_discovered"],
                    summary["files_loaded"],
                    summary["files_skipped_unchanged"],
                    summary["files_quarantined"],
                    summary["files_unmatched"],
                    summary["total_raw_rows_loaded"],
                    summary["dbt_tests_passed"],
                    summary["dbt_tests_failed"],
                    summary["overall_dq_score"],
                    summary["reconciliation_passed"],
                    summary["injected_errors_total"],
                    summary["injected_errors_caught"],
                ],
            )

    def log_pipeline_step(
        self,
        run_id: str,
        step_order: int,
        step_name: str,
        status: str,
        duration_seconds: float,
        started_at: datetime,
        finished_at: datetime,
        retries: int = 0,
        error_message: str | None = None,
        details: str | None = None,
    ) -> None:
        with self.connect() as con:
            con.execute(
                """
                INSERT OR REPLACE INTO qa.pipeline_steps VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                [
                    run_id,
                    step_order,
                    step_name,
                    status,
                    round(float(duration_seconds), 3),
                    int(retries),
                    error_message,
                    details,
                    started_at,
                    finished_at,
                ],
            )
