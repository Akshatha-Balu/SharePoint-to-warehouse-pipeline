"""Automated QA layer: reconciliation checks, DQ scoring, error injection audit, and reports."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.config import PipelineSettings
from src.warehouse.duckdb_client import DuckDBWarehouse


def _safe_scalar(con, sql: str, default: float = 0.0) -> float:
    val = con.execute(sql).fetchone()[0]
    return float(val) if val is not None else default


def _parse_dbt_results(dbt_project_dir: Path) -> tuple[int, int, list[dict[str, Any]]]:
    """Read dbt run_results.json after `dbt test` to capture exact pass/fail counts."""
    results_path = dbt_project_dir / "target" / "run_results.json"
    if not results_path.exists():
        return 0, 0, []

    with results_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    passed = 0
    failed = 0
    details: list[dict[str, Any]] = []
    for res in data.get("results", []):
        unique_id = res.get("unique_id", "")
        if not unique_id.startswith("test."):
            continue
        status = res.get("status", "unknown")
        if status == "pass":
            passed += 1
        elif status in {"fail", "error"}:
            failed += 1
        details.append(
            {
                "test_id": unique_id,
                "status": status,
                "failures": res.get("failures", 0),
                "execution_time": round(float(res.get("execution_time", 0.0)), 3),
                "message": res.get("message") or "",
            }
        )
    return passed, failed, details


def run_qa_and_reconciliation(
    warehouse: DuckDBWarehouse,
    settings: PipelineSettings,
    run_id: str,
    dbt_tests_passed: int = 0,
    dbt_tests_failed: int = 0,
    dbt_test_details: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Execute end-to-end reconciliation checks, DQ scorecards, and error-injection audits."""
    now = datetime.now(timezone.utc)
    tolerance = settings.revenue_tolerance
    reconciliations: list[dict[str, Any]] = []
    dq_scores: list[dict[str, Any]] = []
    error_audit: list[dict[str, Any]] = []

    with warehouse.connect() as con:
        # ------------------------------------------------------------------
        # 1. Excel -> Raw Row Count Reconciliation
        # ------------------------------------------------------------------
        ingested_files = con.execute(
            """
            SELECT filename, dataset, excel_rows_seen, blank_rows_skipped,
                   footer_rows_skipped, raw_rows_loaded, status
            FROM _meta.file_ingestion_log
            WHERE status = 'LOADED'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
            """
        ).fetchall()

        for filename, dataset, excel_seen, blanks, footers, raw_loaded, _ in ingested_files:
            expected_loaded = excel_seen - blanks - footers
            diff = raw_loaded - expected_loaded
            reconciliations.append(
                {
                    "check_name": f"excel_to_raw_rows:{filename}",
                    "layer_pair": "excel -> raw",
                    "dataset": dataset,
                    "source_value": float(expected_loaded),
                    "target_value": float(raw_loaded),
                    "difference": float(diff),
                    "tolerance": 0.0,
                    "passed": abs(diff) == 0,
                    "details": (
                        f"excel_seen={excel_seen}, blank_skipped={blanks}, "
                        f"footer_skipped={footers}, raw_loaded={raw_loaded}"
                    ),
                }
            )

        # ------------------------------------------------------------------
        # 2. Raw -> Staging / Marts Row Conservation
        # ------------------------------------------------------------------
        # Customers
        raw_cust = _safe_scalar(con, "SELECT COUNT(*) FROM raw.customers")
        mart_cust = _safe_scalar(con, "SELECT COUNT(*) FROM marts.dim_customers")
        quar_cust = _safe_scalar(
            con,
            "SELECT COUNT(*) FROM staging.stg_customers WHERE NOT is_valid_row OR is_duplicate_pk",
        )
        cust_diff = (mart_cust + quar_cust) - raw_cust
        reconciliations.append(
            {
                "check_name": "raw_to_mart_rows:customers",
                "layer_pair": "raw -> dim_customers + flagged",
                "dataset": "customers",
                "source_value": raw_cust,
                "target_value": mart_cust + quar_cust,
                "difference": cust_diff,
                "tolerance": 0.0,
                "passed": abs(cust_diff) == 0,
                "details": f"raw={int(raw_cust)}, dim_valid={int(mart_cust)}, flagged_or_dup={int(quar_cust)}",
            }
        )

        # Products
        raw_prod = _safe_scalar(con, "SELECT COUNT(*) FROM raw.products")
        mart_prod = _safe_scalar(con, "SELECT COUNT(*) FROM marts.dim_products")
        quar_prod = _safe_scalar(
            con,
            "SELECT COUNT(*) FROM staging.stg_products WHERE NOT is_valid_row OR is_duplicate_pk",
        )
        prod_diff = (mart_prod + quar_prod) - raw_prod
        reconciliations.append(
            {
                "check_name": "raw_to_mart_rows:products",
                "layer_pair": "raw -> dim_products + flagged",
                "dataset": "products",
                "source_value": raw_prod,
                "target_value": mart_prod + quar_prod,
                "difference": prod_diff,
                "tolerance": 0.0,
                "passed": abs(prod_diff) == 0,
                "details": f"raw={int(raw_prod)}, dim_valid={int(mart_prod)}, flagged_or_dup={int(quar_prod)}",
            }
        )

        # Sales
        raw_sales = _safe_scalar(con, "SELECT COUNT(*) FROM raw.sales_transactions")
        fct_sales = _safe_scalar(con, "SELECT COUNT(*) FROM marts.fct_sales")
        quar_sales = _safe_scalar(con, "SELECT COUNT(*) FROM marts.fct_sales_quarantine")
        sales_diff = (fct_sales + quar_sales) - raw_sales
        reconciliations.append(
            {
                "check_name": "raw_to_mart_rows:sales_transactions",
                "layer_pair": "raw -> fct_sales + quarantine",
                "dataset": "sales_transactions",
                "source_value": raw_sales,
                "target_value": fct_sales + quar_sales,
                "difference": sales_diff,
                "tolerance": 0.0,
                "passed": abs(sales_diff) == 0,
                "details": f"raw={int(raw_sales)}, fct_valid={int(fct_sales)}, fct_quarantine={int(quar_sales)}",
            }
        )

        # ------------------------------------------------------------------
        # 3. Revenue Parity Reconciliation (Staging -> Mart + Quarantine)
        # ------------------------------------------------------------------
        stg_rev = _safe_scalar(con, "SELECT COALESCE(SUM(net_amount), 0) FROM staging.stg_sales")
        mart_rev = _safe_scalar(con, "SELECT COALESCE(SUM(net_amount), 0) FROM marts.fct_sales")
        quar_rev = _safe_scalar(con, "SELECT COALESCE(SUM(net_amount), 0) FROM marts.fct_sales_quarantine")
        rev_diff = round((mart_rev + quar_rev) - stg_rev, 4)
        reconciliations.append(
            {
                "check_name": "revenue_parity:sales_transactions",
                "layer_pair": "staging -> fct_sales + quarantine",
                "dataset": "sales_transactions",
                "source_value": round(stg_rev, 2),
                "target_value": round(mart_rev + quar_rev, 2),
                "difference": rev_diff,
                "tolerance": tolerance,
                "passed": abs(rev_diff) <= tolerance,
                "details": f"staging={stg_rev:.2f}, mart={mart_rev:.2f}, quarantine={quar_rev:.2f}",
            }
        )

        # Summary mart parity check
        summary_rev = _safe_scalar(con, "SELECT COALESCE(SUM(total_net_revenue), 0) FROM marts.mart_daily_sales_summary")
        sum_diff = round(summary_rev - mart_rev, 4)
        reconciliations.append(
            {
                "check_name": "revenue_parity:daily_summary",
                "layer_pair": "fct_sales -> mart_daily_sales_summary",
                "dataset": "sales_transactions",
                "source_value": round(mart_rev, 2),
                "target_value": round(summary_rev, 2),
                "difference": sum_diff,
                "tolerance": tolerance,
                "passed": abs(sum_diff) <= tolerance,
                "details": f"fct_sales={mart_rev:.2f}, daily_summary={summary_rev:.2f}",
            }
        )

        # ------------------------------------------------------------------
        # 4. Data Quality Scorecards (0-100) per Dataset
        # ------------------------------------------------------------------
        dataset_sql = [
            (
                "customers",
                "staging.stg_customers",
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN customer_id IS NOT NULL AND customer_name IS NOT NULL
                              AND email IS NOT NULL AND segment IS NOT NULL
                              AND region IS NOT NULL AND signup_date IS NOT NULL THEN 1 ELSE 0 END) AS complete_rows,
                    SUM(CASE WHEN NOT is_duplicate_pk THEN 1 ELSE 0 END) AS unique_rows,
                    SUM(CASE WHEN is_valid_row THEN 1 ELSE 0 END) AS valid_rows,
                    COUNT(*) AS ri_rows
                FROM staging.stg_customers
                """,
            ),
            (
                "products",
                "staging.stg_products",
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN product_id IS NOT NULL AND product_name IS NOT NULL
                              AND category IS NOT NULL AND unit_cost IS NOT NULL
                              AND list_price IS NOT NULL THEN 1 ELSE 0 END) AS complete_rows,
                    SUM(CASE WHEN NOT is_duplicate_pk THEN 1 ELSE 0 END) AS unique_rows,
                    SUM(CASE WHEN is_valid_row THEN 1 ELSE 0 END) AS valid_rows,
                    COUNT(*) AS ri_rows
                FROM staging.stg_products
                """,
            ),
            (
                "sales_transactions",
                "staging.stg_sales",
                """
                SELECT
                    COUNT(*) AS total,
                    SUM(CASE WHEN transaction_id IS NOT NULL AND transaction_date IS NOT NULL
                              AND customer_id IS NOT NULL AND product_id IS NOT NULL
                              AND quantity IS NOT NULL AND unit_price IS NOT NULL THEN 1 ELSE 0 END) AS complete_rows,
                    SUM(CASE WHEN NOT is_duplicate_pk THEN 1 ELSE 0 END) AS unique_rows,
                    SUM(CASE WHEN is_valid_row AND NOT is_duplicate_pk THEN 1 ELSE 0 END) AS valid_rows,
                    SUM(CASE WHEN customer_exists AND product_exists THEN 1 ELSE 0 END) AS ri_rows
                FROM staging.stg_sales
                """,
            ),
        ]

        for ds_name, _, sql in dataset_sql:
            total, complete_r, unique_r, valid_r, ri_r = con.execute(sql).fetchone()
            total = max(int(total or 0), 1)
            comp = round(100.0 * (complete_r or 0) / total, 2)
            uniq = round(100.0 * (unique_r or 0) / total, 2)
            valid = round(100.0 * (valid_r or 0) / total, 2)
            ri = round(100.0 * (ri_r or 0) / total, 2)
            overall = round((comp + uniq + valid + ri) / 4.0, 2)
            dq_scores.append(
                {
                    "dataset": ds_name,
                    "total_rows": int(total),
                    "completeness_score": comp,
                    "uniqueness_score": uniq,
                    "validity_score": valid,
                    "referential_integrity_score": ri,
                    "overall_score": overall,
                }
            )

        # ------------------------------------------------------------------
        # 5. Injected Error Detection Benchmark
        # ------------------------------------------------------------------
        manifest_path = settings.resolve(settings.error_manifest_path)
        if manifest_path.exists():
            with manifest_path.open("r", encoding="utf-8") as f:
                manifest = json.load(f)

            quarantined_files = {
                row[0]: row[1]
                for row in con.execute(
                    """
                    SELECT filename, quarantine_reason
                    FROM _meta.file_ingestion_log
                    WHERE status = 'QUARANTINED'
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
                    """
                ).fetchall()
            }

            cust_reasons = " | ".join(
                str(r[0])
                for r in con.execute(
                    "SELECT dq_failure_reasons FROM staging.stg_customers WHERE dq_failure_reasons IS NOT NULL AND dq_failure_reasons != ''"
                ).fetchall()
            )
            prod_reasons = " | ".join(
                str(r[0])
                for r in con.execute(
                    "SELECT dq_failure_reasons FROM staging.stg_products WHERE dq_failure_reasons IS NOT NULL AND dq_failure_reasons != ''"
                ).fetchall()
            )
            sales_reasons_by_file = {
                r[0]: str(r[1])
                for r in con.execute(
                    """
                    SELECT _source_file, STRING_AGG(dq_failure_reasons, ' | ')
                    FROM marts.fct_sales_quarantine
                    GROUP BY _source_file
                    """
                ).fetchall()
            }

            file_checks_by_file = {
                r[0]: str(r[1])
                for r in con.execute(
                    """
                    SELECT filename, issues_json
                    FROM qa.file_checks
                    QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY checked_at DESC) = 1
                    """
                ).fetchall()
            }

            for err in manifest.get("errors", []):
                eid = err["error_id"]
                etype = err["error_type"]
                tfile = err["target_file"]
                detected = False
                mechanism = ""

                if etype == "missing_required_column":
                    reason = quarantined_files.get(tfile, "")
                    detected = "Missing required column" in reason
                    mechanism = "schema_contract_quarantine" if detected else "not_detected"
                elif etype == "missing_expected_sheet":
                    reason = quarantined_files.get(tfile, "")
                    detected = "Expected sheet" in reason
                    mechanism = "schema_contract_quarantine" if detected else "not_detected"
                elif etype == "excessive_null_rate":
                    reason = quarantined_files.get(tfile, "")
                    detected = "Null rate" in reason
                    mechanism = "schema_contract_quarantine" if detected else "not_detected"
                elif etype == "duplicate_primary_key":
                    if "customer" in tfile:
                        detected = "DUPLICATE_PK" in cust_reasons
                    elif "product" in tfile:
                        detected = "DUPLICATE_PK" in prod_reasons
                    else:
                        detected = "DUPLICATE_PK" in sales_reasons_by_file.get(tfile, "")
                    in_file_check = "DUPLICATE_PRIMARY_KEY" in file_checks_by_file.get(tfile, "")
                    detected = detected or in_file_check
                    mechanism = "file_check+dbt_staging_dedup" if detected else "not_detected"
                elif etype == "invalid_email_pattern":
                    detected = "INVALID_EMAIL" in cust_reasons
                    mechanism = "file_check+dbt_staging_rule" if detected else "not_detected"
                elif etype == "invalid_enum_value":
                    if "customer" in tfile:
                        detected = "INVALID_SEGMENT" in cust_reasons
                    else:
                        detected = "INVALID_CATEGORY" in prod_reasons
                    mechanism = "file_check+dbt_staging_rule" if detected else "not_detected"
                elif etype == "null_non_nullable":
                    detected = "MISSING_NAME" in cust_reasons
                    mechanism = "file_check+dbt_staging_rule" if detected else "not_detected"
                elif etype == "negative_numeric_bound":
                    detected = "INVALID_UNIT_COST" in prod_reasons
                    mechanism = "file_check+dbt_staging_rule" if detected else "not_detected"
                elif etype == "negative_quantity":
                    detected = "INVALID_QUANTITY" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "file_check+dbt_quarantine" if detected else "not_detected"
                elif etype == "orphan_foreign_key_customer":
                    detected = "ORPHAN_CUSTOMER_ID" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "dbt_referential_integrity_quarantine" if detected else "not_detected"
                elif etype == "orphan_foreign_key_product":
                    detected = "ORPHAN_PRODUCT_ID" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "dbt_referential_integrity_quarantine" if detected else "not_detected"
                elif etype == "null_primary_key":
                    detected = "MISSING_TRANSACTION_ID" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "file_check+dbt_quarantine" if detected else "not_detected"
                elif etype == "out_of_range_discount":
                    detected = "INVALID_DISCOUNT" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "file_check+dbt_quarantine" if detected else "not_detected"
                elif etype == "invalid_data_type":
                    detected = "INVALID_UNIT_PRICE" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "file_check+dbt_quarantine" if detected else "not_detected"
                elif etype == "future_transaction_date":
                    detected = "FUTURE_DATE" in sales_reasons_by_file.get(tfile, "")
                    mechanism = "dbt_business_rule_quarantine" if detected else "not_detected"

                error_audit.append(
                    {
                        "error_id": eid,
                        "error_type": etype,
                        "target_file": tfile,
                        "expected_layer": err["expected_layer"],
                        "description": err["description"],
                        "detected": bool(detected),
                        "detection_mechanism": mechanism,
                    }
                )

        # Persist QA outputs in DuckDB
        con.execute("DELETE FROM qa.reconciliation_results WHERE run_id = ?", [run_id])
        for rec in reconciliations:
            con.execute(
                "INSERT INTO qa.reconciliation_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    run_id,
                    rec["check_name"],
                    rec["layer_pair"],
                    rec["dataset"],
                    rec["source_value"],
                    rec["target_value"],
                    rec["difference"],
                    rec["tolerance"],
                    rec["passed"],
                    rec["details"],
                    now,
                ],
            )

        con.execute("DELETE FROM qa.dq_scores WHERE run_id = ?", [run_id])
        for score in dq_scores:
            con.execute(
                "INSERT INTO qa.dq_scores VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    run_id,
                    score["dataset"],
                    score["total_rows"],
                    score["completeness_score"],
                    score["uniqueness_score"],
                    score["validity_score"],
                    score["referential_integrity_score"],
                    score["overall_score"],
                    now,
                ],
            )

        con.execute("DELETE FROM qa.error_detection_summary WHERE run_id = ?", [run_id])
        for item in error_audit:
            con.execute(
                "INSERT INTO qa.error_detection_summary VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    run_id,
                    item["error_id"],
                    item["error_type"],
                    item["target_file"],
                    item["expected_layer"],
                    item["description"],
                    item["detected"],
                    item["detection_mechanism"],
                    now,
                ],
            )

    overall_dq = round(sum(s["overall_score"] for s in dq_scores) / max(len(dq_scores), 1), 2)
    recon_passed = all(r["passed"] for r in reconciliations)
    errors_total = len(error_audit)
    errors_caught = sum(1 for e in error_audit if e["detected"])

    report = {
        "run_id": run_id,
        "generated_at": now.isoformat(),
        "reconciliation_passed": recon_passed,
        "overall_dq_score": overall_dq,
        "dbt_tests_passed": dbt_tests_passed,
        "dbt_tests_failed": dbt_tests_failed,
        "dbt_test_details": dbt_test_details or [],
        "injected_errors_total": errors_total,
        "injected_errors_caught": errors_caught,
        "reconciliations": reconciliations,
        "dq_scores": dq_scores,
        "error_detection_audit": error_audit,
    }

    _write_reports(settings.resolve(settings.reports_dir), report)
    return report


def _write_reports(reports_dir: Path, report: dict[str, Any]) -> None:
    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = reports_dir / "latest_reconciliation.json"
    with json_path.open("w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    md_lines = [
        f"# Pipeline QA & Reconciliation Report (`{report['run_id']}`)",
        "",
        f"- **Generated At:** {report['generated_at']}",
        f"- **Reconciliation Status:** {'PASS' if report['reconciliation_passed'] else 'FAIL'}",
        f"- **Overall Data Quality Score:** {report['overall_dq_score']:.2f}%",
        f"- **dbt Tests:** {report['dbt_tests_passed']} passed / {report['dbt_tests_failed']} failed",
        f"- **Injected Errors Caught:** {report['injected_errors_caught']} / {report['injected_errors_total']}",
        "",
        "## Source-to-Mart Reconciliation",
        "",
        "| Check | Layer Pair | Source | Target | Diff | Status |",
        "| --- | --- | ---: | ---: | ---: | :---: |",
    ]
    for r in report["reconciliations"]:
        status = "PASS" if r["passed"] else "FAIL"
        md_lines.append(
            f"| `{r['check_name']}` | {r['layer_pair']} | {r['source_value']:.2f} | "
            f"{r['target_value']:.2f} | {r['difference']:.2f} | **{status}** |"
        )

    md_lines.extend(
        [
            "",
            "## Dataset Data Quality Scorecard",
            "",
            "| Dataset | Rows | Completeness | Uniqueness | Validity | Ref. Integrity | Overall |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for s in report["dq_scores"]:
        md_lines.append(
            f"| `{s['dataset']}` | {s['total_rows']} | {s['completeness_score']:.1f}% | "
            f"{s['uniqueness_score']:.1f}% | {s['validity_score']:.1f}% | "
            f"{s['referential_integrity_score']:.1f}% | **{s['overall_score']:.1f}%** |"
        )

    if report["error_detection_audit"]:
        md_lines.extend(
            [
                "",
                "## Injected Error Detection Benchmark",
                "",
                "| ID | Type | Target File | Detected | Mechanism |",
                "| --- | --- | --- | :---: | --- |",
            ]
        )
        for e in report["error_detection_audit"]:
            det = "YES" if e["detected"] else "NO"
            md_lines.append(
                f"| `{e['error_id']}` | `{e['error_type']}` | `{e['target_file']}` | "
                f"**{det}** | `{e['detection_mechanism']}` |"
            )

    md_path = reports_dir / "latest_reconciliation.md"
    with md_path.open("w", encoding="utf-8") as f:
        f.write("\n".join(md_lines) + "\n")
