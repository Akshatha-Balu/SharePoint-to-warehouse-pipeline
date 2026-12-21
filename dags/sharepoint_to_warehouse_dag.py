"""Apache Airflow DAG orchestrating the SharePoint-to-Warehouse Data Pipeline.

Schedule: Daily at 06:00 UTC (configurable)
Flow:
  generate_or_check_source -> ingest_validate_load -> dbt_run -> dbt_test
  -> qa_reconciliation -> notify_summary
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

PROJECT_ROOT = Path(os.getenv("PIPELINE_ROOT", "/opt/airflow/project"))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

logger = logging.getLogger(__name__)


def _on_task_failure(context: dict) -> None:
    """Alert callback emitted whenever an Airflow task exhausts retries."""
    from src.alerts.notifier import AlertNotifier
    from src.config import load_settings

    settings = load_settings()
    notifier = AlertNotifier(
        alerts_dir=settings.resolve(settings.alerts_dir),
        webhook_url_env=settings.webhook_url_env,
        min_severity="WARNING",
        write_jsonl=True,
    )
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    notifier.emit(
        run_id=getattr(dag_run, "run_id", "airflow_unknown"),
        severity="CRITICAL",
        category="AIRFLOW_TASK_FAILURE",
        message=f"Task '{ti.task_id}' failed: {context.get('exception')}",
    )


def _ingest_validate_load_task(**context) -> dict:
    from src.alerts.notifier import AlertNotifier
    from src.config import load_contracts, load_settings
    from src.pipeline import ingest_validate_load
    from src.warehouse.duckdb_client import DuckDBWarehouse

    settings = load_settings()
    contracts = load_contracts(settings.resolve(settings.contracts_dir))
    warehouse = DuckDBWarehouse(settings.resolve(settings.warehouse_path))
    notifier = AlertNotifier(
        alerts_dir=settings.resolve(settings.alerts_dir),
        webhook_url_env=settings.webhook_url_env,
        min_severity=settings.alert_min_severity,
        write_jsonl=settings.write_jsonl_alerts,
    )
    run_id = context["run_id"].replace(":", "_").replace("+", "_")
    stats = ingest_validate_load(
        settings=settings,
        warehouse=warehouse,
        contracts=contracts,
        notifier=notifier,
        run_id=run_id,
    )
    logger.info("Ingest/Validate/Load stats: %s", stats)
    return stats


def _qa_reconciliation_task(**context) -> dict:
    from src.config import load_settings
    from src.qa.reconciler import _parse_dbt_results, run_qa_and_reconciliation
    from src.warehouse.duckdb_client import DuckDBWarehouse

    settings = load_settings()
    warehouse = DuckDBWarehouse(settings.resolve(settings.warehouse_path))
    dbt_dir = settings.resolve(settings.dbt_project_dir)
    run_id = context["run_id"].replace(":", "_").replace("+", "_")

    passed, failed, details = _parse_dbt_results(dbt_dir)
    qa_report = run_qa_and_reconciliation(
        warehouse=warehouse,
        settings=settings,
        run_id=run_id,
        dbt_tests_passed=passed,
        dbt_tests_failed=failed,
        dbt_test_details=details,
    )

    ti = context["ti"]
    ingest_stats = ti.xcom_pull(task_ids="ingest_validate_load") or {}
    now = datetime.utcnow()
    dag_run = context["dag_run"]
    started = dag_run.start_date.replace(tzinfo=None) if dag_run and dag_run.start_date else now
    duration = round(max((now - started).total_seconds(), 0.0), 2)

    warehouse.log_pipeline_run(
        {
            "run_id": run_id,
            "source_mode": settings.source_mode,
            "started_at": started,
            "finished_at": now,
            "duration_seconds": duration,
            "status": "SUCCESS" if qa_report["reconciliation_passed"] and failed == 0 else "SUCCESS_WITH_WARNINGS",
            "files_discovered": ingest_stats.get("files_discovered", 0),
            "files_loaded": ingest_stats.get("files_loaded", 0),
            "files_skipped_unchanged": ingest_stats.get("files_skipped_unchanged", 0),
            "files_quarantined": ingest_stats.get("files_quarantined", 0),
            "files_unmatched": ingest_stats.get("files_unmatched", 0),
            "total_raw_rows_loaded": ingest_stats.get("total_raw_rows_loaded", 0),
            "dbt_tests_passed": passed,
            "dbt_tests_failed": failed,
            "overall_dq_score": qa_report["overall_dq_score"],
            "reconciliation_passed": qa_report["reconciliation_passed"],
            "injected_errors_total": qa_report["injected_errors_total"],
            "injected_errors_caught": qa_report["injected_errors_caught"],
        }
    )

    if not qa_report["reconciliation_passed"]:
        raise ValueError("Source-to-mart reconciliation failed! Check qa.reconciliation_results.")
    return {
        "overall_dq_score": qa_report["overall_dq_score"],
        "injected_errors_caught": qa_report["injected_errors_caught"],
        "injected_errors_total": qa_report["injected_errors_total"],
    }


def _send_summary_alert_task(**context) -> None:
    from src.alerts.notifier import AlertNotifier
    from src.config import load_settings

    settings = load_settings()
    notifier = AlertNotifier(
        alerts_dir=settings.resolve(settings.alerts_dir),
        webhook_url_env=settings.webhook_url_env,
        min_severity="INFO",
        write_jsonl=True,
    )
    ti = context["ti"]
    qa_summary = ti.xcom_pull(task_ids="run_qa_reconciliation") or {}
    run_id = context["run_id"].replace(":", "_").replace("+", "_")
    notifier.emit(
        run_id=run_id,
        severity="INFO",
        category="PIPELINE_RUN_COMPLETE",
        message=(
            f"Run complete | DQ Score={qa_summary.get('overall_dq_score')}% | "
            f"Errors Caught={qa_summary.get('injected_errors_caught')}/"
            f"{qa_summary.get('injected_errors_total')}"
        ),
        details=qa_summary,
    )


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": _on_task_failure,
}

with DAG(
    dag_id="sharepoint_to_warehouse_pipeline",
    default_args=default_args,
    description="End-to-end SharePoint Excel -> Contract Validation -> DuckDB -> dbt -> QA Reconciliation",
    schedule="0 6 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-engineering", "sharepoint", "dbt", "data-quality", "thorogood"],
) as dag:
    ingest_task = PythonOperator(
        task_id="ingest_validate_load",
        python_callable=_ingest_validate_load_task,
    )

    dbt_run_task = BashOperator(
        task_id="run_dbt_models",
        bash_command=(
            "DUCKDB_PATH=/opt/airflow/project/warehouse/analytics.duckdb "
            "dbt run --project-dir /opt/airflow/project/dbt_project "
            "--profiles-dir /opt/airflow/project/dbt_project"
        ),
    )

    dbt_test_task = BashOperator(
        task_id="run_dbt_tests",
        bash_command=(
            "DUCKDB_PATH=/opt/airflow/project/warehouse/analytics.duckdb "
            "dbt test --project-dir /opt/airflow/project/dbt_project "
            "--profiles-dir /opt/airflow/project/dbt_project"
        ),
    )

    qa_task = PythonOperator(
        task_id="run_qa_reconciliation",
        python_callable=_qa_reconciliation_task,
    )

    alert_task = PythonOperator(
        task_id="send_summary_alert",
        python_callable=_send_summary_alert_task,
    )

    ingest_task >> dbt_run_task >> dbt_test_task >> qa_task >> alert_task
