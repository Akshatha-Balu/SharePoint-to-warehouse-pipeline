"""End-to-end SharePoint-to-Warehouse pipeline orchestrator.

Runnable directly from the CLI (`python -m src.pipeline`) or invoked step-by-step
by Apache Airflow tasks (`dags/sharepoint_to_warehouse_dag.py`).
"""

from __future__ import annotations

import argparse
import logging
import subprocess
import sys
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.table import Table

from src.alerts.notifier import AlertNotifier
from src.config import (
    PipelineSettings,
    SchemaContract,
    load_contracts,
    load_settings,
    match_contract,
)
from src.ingestion.base import BaseSourceConnector, SourceFileMeta
from src.ingestion.excel_parser import parse_messy_excel
from src.ingestion.local_client import LocalFolderConnector, compute_sha256
from src.qa.reconciler import _parse_dbt_results, run_qa_and_reconciliation
from src.validation.validator import quarantine_file, validate_parsed_file
from src.warehouse.duckdb_client import DuckDBWarehouse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)
console = Console()


def build_connector(settings: PipelineSettings) -> BaseSourceConnector:
    if settings.source_mode == "sharepoint":
        from src.ingestion.sharepoint_client import SharePointGraphConnector

        return SharePointGraphConnector(
            staging_download_dir=settings.resolve(settings.incoming_dir)
        )
    return LocalFolderConnector(settings.resolve(settings.incoming_dir))


def run_dbt_command(
    command: list[str],
    dbt_project_dir: Path,
    warehouse_path: Path,
) -> subprocess.CompletedProcess[str]:
    """Execute a dbt CLI command pointing explicitly at the configured DuckDB path."""
    dbt_exe = Path(sys.executable).parent / ("dbt.exe" if sys.platform == "win32" else "dbt")
    exe = str(dbt_exe) if dbt_exe.exists() else "dbt"
    full_cmd = [
        exe,
        *command,
        "--project-dir",
        str(dbt_project_dir),
        "--profiles-dir",
        str(dbt_project_dir),
    ]
    env = None
    import os

    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(warehouse_path.resolve())
    logger.info("Running dbt command: %s", " ".join(full_cmd))
    return subprocess.run(full_cmd, capture_output=True, text=True, env=env, check=False)


def _metadata_matches(meta: SourceFileMeta, stored: dict[str, Any] | None) -> bool:
    """Compare remote/local file metadata before downloading to skip unchanged files cheaply."""
    if not stored:
        return False
    # Primary check: eTag (and cTag when available) match
    if meta.etag and stored.get("etag"):
        if meta.etag != stored["etag"]:
            return False
        if meta.ctag and stored.get("ctag") and meta.ctag != stored["ctag"]:
            return False
        return True
    # Fallback check when eTag is absent: compare modified_at timestamp and file size
    stored_mod = stored.get("modified_at")
    stored_size = stored.get("size_bytes")
    if stored_mod is None or stored_size is None:
        return False
    meta_mod_naive = meta.modified_at.replace(tzinfo=None)
    stored_mod_naive = stored_mod.replace(tzinfo=None) if isinstance(stored_mod, datetime) else stored_mod
    return meta_mod_naive == stored_mod_naive and int(meta.size_bytes) == int(stored_size)


def ingest_validate_load(
    settings: PipelineSettings,
    warehouse: DuckDBWarehouse,
    contracts: list[SchemaContract],
    notifier: AlertNotifier,
    run_id: str,
    force_reload: bool = False,
) -> dict[str, int]:
    """Discover metadata, skip unchanged before download, fetch & SHA-256 confirm, validate, load."""
    collect_start = datetime.now(timezone.utc)
    try:
        connector = build_connector(settings)
        files = connector.list_files()
    except Exception as exc:
        collect_end = datetime.now(timezone.utc)
        warehouse.log_pipeline_step(
            run_id,
            1,
            "File collection",
            "FAILED",
            (collect_end - collect_start).total_seconds(),
            collect_start,
            collect_end,
            error_message=str(exc),
        )
        raise

    # Ensure raw tables always exist so dbt models never fail on empty runs
    for contract in contracts:
        warehouse.ensure_raw_table_exists(contract)

    stats = {
        "files_discovered": len(files),
        "files_downloaded": 0,
        "files_confirmed_changed": 0,
        "files_loaded": 0,
        "files_skipped_unchanged": 0,
        "files_skipped_metadata": 0,
        "files_skipped_hash": 0,
        "files_quarantined": 0,
        "files_unmatched": 0,
        "files_deleted_or_renamed": 0,
        "total_raw_rows_loaded": 0,
    }

    # Detect deleted or renamed source files without crashing or deleting warehouse history
    discovered_names = {m.filename for m in files}
    discovered_by_item_id = {m.item_id: m.filename for m in files if m.item_id}
    for known in warehouse.get_known_active_files():
        if known["filename"] not in discovered_names:
            stats["files_deleted_or_renamed"] += 1
            new_name = discovered_by_item_id.get(known["item_id"]) if known.get("item_id") else None
            status = "RENAMED_SOURCE" if (new_name and new_name != known["filename"]) else "DELETED_SOURCE"
            msg = (
                f"Previously tracked file '{known['filename']}' (item_id={known.get('item_id')}) "
                + (f"appears renamed to '{new_name}'." if status == "RENAMED_SOURCE" else "is no longer present at source.")
            )
            notifier.emit(
                run_id=run_id,
                severity="WARNING",
                category=status,
                source_file=known["filename"],
                message=msg,
                details={"item_id": known.get("item_id"), "new_filename": new_name},
            )
            warehouse.log_file_ingestion(
                {
                    "filename": known["filename"],
                    "dataset": known["dataset"],
                    "source_uri": known["source_uri"],
                    "item_id": known.get("item_id"),
                    "etag": known.get("etag"),
                    "ctag": known.get("ctag"),
                    "file_hash": known.get("file_hash"),
                    "size_bytes": known.get("size_bytes"),
                    "modified_at": known.get("modified_at"),
                    "status": status,
                    "run_id": run_id,
                    "quarantine_reason": msg,
                }
            )

    collect_end = datetime.now(timezone.utc)
    warehouse.log_pipeline_step(
        run_id,
        1,
        "File collection",
        "SUCCESS",
        (collect_end - collect_start).total_seconds(),
        collect_start,
        collect_end,
        details=f"Discovered {len(files)} file(s); deleted/renamed={stats['files_deleted_or_renamed']}.",
    )

    quarantine_root = settings.resolve(settings.quarantine_dir)
    incoming_dir = settings.resolve(settings.incoming_dir)
    val_seconds = 0.0
    load_seconds = 0.0
    val_start_overall = datetime.now(timezone.utc)
    load_start_overall = val_start_overall
    load_error: str | None = None
    val_errors: list[str] = []

    for meta in files:
        contract = match_contract(meta.filename, contracts)
        if not contract:
            stats["files_unmatched"] += 1
            notifier.emit(
                run_id=run_id,
                severity="WARNING",
                category="UNMATCHED_FILE",
                source_file=meta.filename,
                message=f"No schema contract matched '{meta.filename}'. Skipped.",
            )
            warehouse.log_file_ingestion(
                {
                    "filename": meta.filename,
                    "dataset": "unmatched",
                    "source_uri": meta.source_uri,
                    "item_id": meta.item_id,
                    "etag": meta.etag,
                    "ctag": meta.ctag,
                    "file_hash": meta.content_hash,
                    "size_bytes": meta.size_bytes,
                    "modified_at": meta.modified_at,
                    "status": "UNMATCHED",
                    "run_id": run_id,
                }
            )
            continue

        # Stage 1: Metadata-first change detection (skip BEFORE downloading!)
        stored_meta = warehouse.get_last_file_metadata(meta.filename)
        if not force_reload and _metadata_matches(meta, stored_meta):
            stats["files_skipped_unchanged"] += 1
            stats["files_skipped_metadata"] += 1
            status_label = (
                "SKIPPED_KNOWN_QUARANTINED"
                if stored_meta and stored_meta.get("status") in {"QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"}
                else "SKIPPED_UNCHANGED"
            )
            logger.info(
                "%s (metadata match, skipped download): %s (item_id=%s, etag=%s)",
                status_label,
                meta.filename,
                meta.item_id,
                meta.etag,
            )
            warehouse.log_file_ingestion(
                {
                    "filename": meta.filename,
                    "dataset": contract.dataset,
                    "source_uri": meta.source_uri,
                    "item_id": meta.item_id,
                    "etag": meta.etag,
                    "ctag": meta.ctag,
                    "file_hash": stored_meta.get("file_hash") if stored_meta else None,
                    "size_bytes": meta.size_bytes,
                    "modified_at": meta.modified_at,
                    "status": status_label,
                    "run_id": run_id,
                }
            )
            continue

        # Stage 2: Download only new or potentially changed files, then verify SHA-256
        local_path = connector.fetch_file(meta, incoming_dir)
        stats["files_downloaded"] += 1
        actual_hash = compute_sha256(local_path)
        meta = replace(meta, content_hash=actual_hash, local_path=local_path)

        if not force_reload and stored_meta and stored_meta.get("file_hash") == actual_hash:
            stats["files_skipped_unchanged"] += 1
            stats["files_skipped_hash"] += 1
            status_label = (
                "SKIPPED_KNOWN_QUARANTINED"
                if stored_meta.get("status") in {"QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"}
                else "SKIPPED_UNCHANGED"
            )
            logger.info(
                "%s (SHA-256 unchanged after metadata drift): %s (hash=%s...)",
                status_label,
                meta.filename,
                actual_hash[:10],
            )
            warehouse.log_file_ingestion(
                {
                    "filename": meta.filename,
                    "dataset": contract.dataset,
                    "source_uri": meta.source_uri,
                    "item_id": meta.item_id,
                    "etag": meta.etag,
                    "ctag": meta.ctag,
                    "file_hash": actual_hash,
                    "size_bytes": meta.size_bytes,
                    "modified_at": meta.modified_at,
                    "status": status_label,
                    "run_id": run_id,
                }
            )
            continue

        stats["files_confirmed_changed"] += 1
        t_val_s = datetime.now(timezone.utc)
        parse_result = parse_messy_excel(local_path, contract)
        report = validate_parsed_file(meta.filename, parse_result, contract)
        val_seconds += (datetime.now(timezone.utc) - t_val_s).total_seconds()

        if not report.passed:
            val_errors.append(f"{meta.filename}: {report.quarantine_reason}")
            quarantined_path = quarantine_file(local_path, quarantine_root, run_id, report)
            stats["files_quarantined"] += 1
            notifier.emit(
                run_id=run_id,
                severity="ERROR",
                category="CONTRACT_VIOLATION_QUARANTINE",
                source_file=meta.filename,
                message=f"Quarantined '{meta.filename}': {report.quarantine_reason}",
                details=report.to_dict(),
            )
            warehouse.log_file_check(run_id, report.to_dict())
            warehouse.log_file_ingestion(
                {
                    "filename": meta.filename,
                    "dataset": contract.dataset,
                    "source_uri": meta.source_uri,
                    "item_id": meta.item_id,
                    "etag": meta.etag,
                    "ctag": meta.ctag,
                    "file_hash": meta.content_hash,
                    "size_bytes": meta.size_bytes,
                    "modified_at": meta.modified_at,
                    "status": "QUARANTINED",
                    "run_id": run_id,
                    "header_row_index": parse_result.header_row_index,
                    "excel_rows_seen": parse_result.excel_data_rows_seen,
                    "blank_rows_skipped": parse_result.blank_rows_skipped,
                    "footer_rows_skipped": parse_result.footer_rows_skipped,
                    "raw_rows_loaded": 0,
                    "merged_ranges_unmerged": parse_result.merged_ranges_unmerged,
                    "error_count": report.error_count,
                    "warning_count": report.warning_count,
                    "quarantine_reason": report.quarantine_reason,
                    "quarantined_path": str(quarantined_path),
                }
            )
            continue

        # Emit warnings for row-level DQ anomalies caught pre-load
        if report.warning_count > 0:
            notifier.emit(
                run_id=run_id,
                severity="WARNING",
                category="ROW_LEVEL_DQ_WARNINGS",
                source_file=meta.filename,
                message=(
                    f"Loaded '{meta.filename}' into raw with {report.warning_count} "
                    f"row-level DQ warning(s) flagged for dbt quarantine."
                ),
                details={"warnings": [i.to_dict() for i in report.issues if i.severity == "WARNING"]},
            )

        t_load_s = datetime.now(timezone.utc)
        try:
            rows_loaded = warehouse.load_raw_dataframe(parse_result.df, contract, meta, run_id)
        except Exception as exc:
            load_error = f"{meta.filename}: {exc}"
            load_seconds += (datetime.now(timezone.utc) - t_load_s).total_seconds()
            warehouse.log_pipeline_step(
                run_id,
                3,
                "Loading",
                "FAILED",
                load_seconds,
                load_start_overall,
                datetime.now(timezone.utc),
                error_message=load_error,
            )
            raise
        load_seconds += (datetime.now(timezone.utc) - t_load_s).total_seconds()
        stats["files_loaded"] += 1
        stats["total_raw_rows_loaded"] += rows_loaded

        warehouse.log_file_check(run_id, report.to_dict())
        warehouse.log_file_ingestion(
            {
                "filename": meta.filename,
                "dataset": contract.dataset,
                "source_uri": meta.source_uri,
                "item_id": meta.item_id,
                "etag": meta.etag,
                "ctag": meta.ctag,
                "file_hash": meta.content_hash,
                "size_bytes": meta.size_bytes,
                "modified_at": meta.modified_at,
                "status": "LOADED",
                "run_id": run_id,
                "header_row_index": parse_result.header_row_index,
                "excel_rows_seen": parse_result.excel_data_rows_seen,
                "blank_rows_skipped": parse_result.blank_rows_skipped,
                "footer_rows_skipped": parse_result.footer_rows_skipped,
                "raw_rows_loaded": rows_loaded,
                "merged_ranges_unmerged": parse_result.merged_ranges_unmerged,
                "error_count": report.error_count,
                "warning_count": report.warning_count,
            }
        )
        logger.info(
            "LOADED: %s -> %s (%d rows, header_row=%s, unmerged=%d, footers_skipped=%d, warnings=%d)",
            meta.filename,
            contract.target_raw_table,
            rows_loaded,
            parse_result.header_row_index,
            parse_result.merged_ranges_unmerged,
            parse_result.footer_rows_skipped,
            report.warning_count,
        )

    now_end = datetime.now(timezone.utc)
    val_status = (
        "WARNING"
        if val_errors
        else ("SKIPPED" if stats["files_confirmed_changed"] == 0 else "SUCCESS")
    )
    warehouse.log_pipeline_step(
        run_id,
        2,
        "Validation",
        val_status,
        val_seconds,
        val_start_overall,
        now_end,
        error_message="; ".join(val_errors) if val_errors else None,
        details=(
            f"Checked={stats['files_confirmed_changed']}, quarantined={stats['files_quarantined']}, "
            f"skipped_metadata={stats['files_skipped_metadata']}, skipped_hash={stats['files_skipped_hash']}."
        ),
    )
    load_status = "SKIPPED" if stats["files_loaded"] == 0 else "SUCCESS"
    warehouse.log_pipeline_step(
        run_id,
        3,
        "Loading",
        load_status,
        load_seconds,
        load_start_overall,
        now_end,
        error_message=load_error,
        details=f"Loaded {stats['files_loaded']} file(s), {stats['total_raw_rows_loaded']} row(s) into raw.*.",
    )

    logger.info(
        "Change detection summary: discovered=%d, skipped_metadata=%d, downloaded=%d, "
        "skipped_hash=%d, confirmed_changed=%d, loaded=%d, quarantined=%d",
        stats["files_discovered"],
        stats["files_skipped_metadata"],
        stats["files_downloaded"],
        stats["files_skipped_hash"],
        stats["files_confirmed_changed"],
        stats["files_loaded"],
        stats["files_quarantined"],
    )
    return stats


def run_pipeline(force_reload: bool = False, skip_dbt: bool = False) -> dict[str, Any]:
    """Execute the full end-to-end pipeline and persist audit metrics in DuckDB."""
    settings = load_settings()
    contracts = load_contracts(settings.resolve(settings.contracts_dir))
    warehouse_path = settings.resolve(settings.warehouse_path)
    warehouse = DuckDBWarehouse(warehouse_path)
    notifier = AlertNotifier(
        alerts_dir=settings.resolve(settings.alerts_dir),
        webhook_url_env=settings.webhook_url_env,
        min_severity=settings.alert_min_severity,
        write_jsonl=settings.write_jsonl_alerts,
    )

    started_at = datetime.now(timezone.utc)
    run_id = f"run_{started_at.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
    logger.info("Starting pipeline run %s (source_mode=%s)", run_id, settings.source_mode)

    ingest_stats = ingest_validate_load(
        settings=settings,
        warehouse=warehouse,
        contracts=contracts,
        notifier=notifier,
        run_id=run_id,
        force_reload=force_reload,
    )

    dbt_tests_passed = 0
    dbt_tests_failed = 0
    dbt_test_details: list[dict[str, Any]] = []

    dbt_dir = settings.resolve(settings.dbt_project_dir)
    t_dbt_start = datetime.now(timezone.utc)
    if not skip_dbt:
        run_proc = run_dbt_command(["run"], dbt_dir, warehouse_path)
        if run_proc.returncode != 0:
            t_dbt_end = datetime.now(timezone.utc)
            err_msg = f"dbt run failed with exit code {run_proc.returncode}: {(run_proc.stderr or run_proc.stdout)[-500:]}"
            warehouse.log_pipeline_step(
                run_id,
                4,
                "Transformation",
                "FAILED",
                (t_dbt_end - t_dbt_start).total_seconds(),
                t_dbt_start,
                t_dbt_end,
                error_message=err_msg,
            )
            logger.error("dbt run failed:\n%s\n%s", run_proc.stdout, run_proc.stderr)
            raise RuntimeError(f"dbt run failed with exit code {run_proc.returncode}")
        logger.info("dbt run completed successfully.")

        test_proc = run_dbt_command(["test"], dbt_dir, warehouse_path)
        dbt_tests_passed, dbt_tests_failed, dbt_test_details = _parse_dbt_results(dbt_dir)
        t_dbt_end = datetime.now(timezone.utc)
        dbt_status = "SUCCESS" if test_proc.returncode == 0 else "WARNING"
        dbt_err = f"{dbt_tests_failed} dbt test(s) failed." if dbt_tests_failed > 0 else None
        warehouse.log_pipeline_step(
            run_id,
            4,
            "Transformation",
            dbt_status,
            (t_dbt_end - t_dbt_start).total_seconds(),
            t_dbt_start,
            t_dbt_end,
            error_message=dbt_err,
            details=f"dbt run succeeded; dbt test {dbt_tests_passed} passed / {dbt_tests_failed} failed.",
        )
        if test_proc.returncode != 0:
            notifier.emit(
                run_id=run_id,
                severity="WARNING",
                category="DBT_TEST_FAILURES",
                message=f"dbt test reported {dbt_tests_failed} failing test(s).",
            )
        logger.info("dbt test completed: %d passed, %d failed.", dbt_tests_passed, dbt_tests_failed)
    else:
        t_dbt_end = datetime.now(timezone.utc)
        warehouse.log_pipeline_step(
            run_id,
            4,
            "Transformation",
            "SKIPPED",
            0.0,
            t_dbt_start,
            t_dbt_end,
            details="Skipped via --skip-dbt flag.",
        )

    t_recon_start = datetime.now(timezone.utc)
    try:
        qa_report = run_qa_and_reconciliation(
            warehouse=warehouse,
            settings=settings,
            run_id=run_id,
            dbt_tests_passed=dbt_tests_passed,
            dbt_tests_failed=dbt_tests_failed,
            dbt_test_details=dbt_test_details,
        )
        t_recon_end = datetime.now(timezone.utc)
        recon_status = "SUCCESS" if qa_report["reconciliation_passed"] else "FAILED"
        failed_checks = [r["check_name"] for r in qa_report["reconciliations"] if not r["passed"]]
        warehouse.log_pipeline_step(
            run_id,
            5,
            "Reconciliation",
            recon_status,
            (t_recon_end - t_recon_start).total_seconds(),
            t_recon_start,
            t_recon_end,
            error_message=f"Failed checks: {', '.join(failed_checks)}" if failed_checks else None,
            details=f"{len(qa_report['reconciliations'])} check(s) executed; DQ={qa_report['overall_dq_score']:.2f}%.",
        )
    except Exception as exc:
        t_recon_end = datetime.now(timezone.utc)
        warehouse.log_pipeline_step(
            run_id,
            5,
            "Reconciliation",
            "FAILED",
            (t_recon_end - t_recon_start).total_seconds(),
            t_recon_start,
            t_recon_end,
            error_message=str(exc),
        )
        raise

    finished_at = datetime.now(timezone.utc)
    duration = round((finished_at - started_at).total_seconds(), 2)
    status = "SUCCESS" if qa_report["reconciliation_passed"] and dbt_tests_failed == 0 else "SUCCESS_WITH_WARNINGS"

    summary = {
        "run_id": run_id,
        "source_mode": settings.source_mode,
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": duration,
        "status": status,
        **ingest_stats,
        "dbt_tests_passed": dbt_tests_passed,
        "dbt_tests_failed": dbt_tests_failed,
        "overall_dq_score": qa_report["overall_dq_score"],
        "reconciliation_passed": qa_report["reconciliation_passed"],
        "injected_errors_total": qa_report["injected_errors_total"],
        "injected_errors_caught": qa_report["injected_errors_caught"],
    }
    warehouse.log_pipeline_run(summary)
    _print_summary(summary, qa_report)
    return summary


def _print_summary(summary: dict[str, Any], qa_report: dict[str, Any]) -> None:
    table = Table(title=f"Pipeline Run Summary — {summary['run_id']}")
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="bold white")
    table.add_row("Status", summary["status"])
    table.add_row("Duration (s)", f"{summary['duration_seconds']:.2f}")
    table.add_row("Files Discovered", str(summary["files_discovered"]))
    table.add_row("Files Loaded", str(summary["files_loaded"]))
    table.add_row("Files Skipped (Unchanged)", str(summary["files_skipped_unchanged"]))
    table.add_row("Files Quarantined", str(summary["files_quarantined"]))
    table.add_row("Raw Rows Loaded", str(summary["total_raw_rows_loaded"]))
    table.add_row("dbt Tests (Pass / Fail)", f"{summary['dbt_tests_passed']} / {summary['dbt_tests_failed']}")
    table.add_row("Overall DQ Score", f"{summary['overall_dq_score']:.2f}%")
    table.add_row("Reconciliation", "PASS" if summary["reconciliation_passed"] else "FAIL")
    table.add_row(
        "Injected Errors Caught",
        f"{summary['injected_errors_caught']} / {summary['injected_errors_total']}",
    )
    console.print(table)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the SharePoint-to-Warehouse pipeline.")
    parser.add_argument("--force-reload", action="store_true", help="Bypass SHA-256 change detection.")
    parser.add_argument("--skip-dbt", action="store_true", help="Run ingest/validate/load only.")
    args = parser.parse_args()
    run_pipeline(force_reload=args.force_reload, skip_dbt=args.skip_dbt)


if __name__ == "__main__":
    main()
