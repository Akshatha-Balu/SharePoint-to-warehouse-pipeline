"""Enterprise Data Quality Monitor — 6-Page Streamlit Dashboard.

Pages:
1. Overview (default executive landing view + real step execution flow + run comparison)
2. File Management (summary table + file-level drill-down + before/after counts + downloads)
3. Data Quality (4 dimensions with explicit formulas & plain-English explanations)
4. Reconciliation (Matched / Within tolerance / Mismatch / Needs investigation + download)
5. Business Insights (revenue by category/region/channel, daily trend, orders, top products)
6. Pipeline & Error Logs (run history, step timings/retries/errors, downloadable logs, technical audit)
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT_DIR / "warehouse" / "analytics.duckdb"
DB_PATH = Path(os.getenv("DUCKDB_PATH", str(DEFAULT_DB)))
ALERTS_FILE = ROOT_DIR / "data" / "alerts" / "alerts.jsonl"

st.set_page_config(
    page_title="Enterprise Data Quality Monitor",
    page_icon="🛡️",
    layout="wide",
)

# ---------------------------------------------------------------------------
# Safe database helpers (table checks + friendly errors, zero raw tracebacks)
# ---------------------------------------------------------------------------


def _connect() -> duckdb.DuckDBPyConnection | None:
    if not DB_PATH.exists():
        return None
    try:
        return duckdb.connect(str(DB_PATH), read_only=True)
    except Exception:
        return None


@st.cache_data(ttl=15)
def table_exists(schema: str, table: str) -> bool:
    con = _connect()
    if con is None:
        return False
    try:
        row = con.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table],
        ).fetchone()
        return bool(row and row[0] > 0)
    except Exception:
        return False
    finally:
        con.close()


@st.cache_data(ttl=15)
def safe_query(sql: str, params: tuple[Any, ...] = ()) -> tuple[pd.DataFrame, str | None]:
    con = _connect()
    if con is None:
        return pd.DataFrame(), "Unable to connect to the warehouse. Please contact the technical team."
    try:
        return con.execute(sql, list(params)).df(), None
    except Exception:
        return pd.DataFrame(), "Unable to load this section right now. Please contact the technical team."
    finally:
        con.close()


def _to_csv_bytes(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False).encode("utf-8")


def _status_badge(status: str) -> str:
    s = str(status).upper()
    if s in {"SUCCESS", "LOADED", "MATCHED", "PASS", "PASSED"}:
        return f"🟢 {status}"
    if s in {"WARNING", "SUCCESS_WITH_WARNINGS", "WITHIN TOLERANCE", "SKIPPED"}:
        return f"🟡 {status}"
    if s in {"FAILED", "QUARANTINED", "ERROR", "MISMATCH", "FAIL"}:
        return f"🔴 {status}"
    return f"⚪ {status}"


def _classify_recon_status(passed: bool, diff: float, tolerance: float) -> str:
    if not passed:
        if pd.isna(diff):
            return "Needs investigation"
        return "Mismatch"
    if abs(float(diff)) == 0.0:
        return "Matched"
    if abs(float(diff)) <= float(tolerance):
        return "Within tolerance"
    return "Needs investigation"


# ---------------------------------------------------------------------------
# Sidebar Navigation & Warehouse Readiness Check
# ---------------------------------------------------------------------------
st.sidebar.title("Enterprise Data Quality Monitor")
page = st.sidebar.radio(
    "Navigation",
    options=[
        "1. Overview",
        "2. File Management",
        "3. Data Quality",
        "4. Reconciliation",
        "5. Business Insights",
        "6. Pipeline & Error Logs",
    ],
    index=0,
)

if not DB_PATH.exists():
    st.title("Enterprise Data Quality Monitor")
    st.warning(
        "Unable to connect to the warehouse database. "
        "Please run the pipeline first or contact the technical team."
    )
    st.stop()

con_check = _connect()
if con_check is None:
    st.title("Enterprise Data Quality Monitor")
    st.error("Unable to connect to the warehouse. Please contact the technical team.")
    st.stop()
con_check.close()

if not table_exists("qa", "pipeline_runs"):
    st.title("Enterprise Data Quality Monitor")
    st.info("No pipeline runs have been recorded yet.")
    st.stop()

runs_df, runs_err = safe_query("SELECT * FROM qa.pipeline_runs ORDER BY started_at DESC")
if runs_err:
    st.error(runs_err)
    st.stop()
if runs_df.empty:
    st.title("Enterprise Data Quality Monitor")
    st.info("No pipeline runs have been recorded yet.")
    st.stop()

selected_run_id = st.sidebar.selectbox(
    "Inspect Pipeline Run",
    options=runs_df["run_id"].tolist(),
    index=0,
)
run_row = runs_df[runs_df["run_id"] == selected_run_id].iloc[0]

st.sidebar.markdown("---")
st.sidebar.markdown(f"**Source Mode:** `{run_row['source_mode']}`")
st.sidebar.markdown(f"**Run Status:** {_status_badge(run_row['status'])}")
st.sidebar.markdown(f"**Duration:** `{float(run_row['duration_seconds']):.2f}s`")
if st.sidebar.button("Refresh Metrics"):
    st.cache_data.clear()
    st.rerun()

# Helper queries reused across pages
has_ingest_log = table_exists("_meta", "file_ingestion_log")
has_file_checks = table_exists("qa", "file_checks")
has_recon = table_exists("qa", "reconciliation_results")
has_dq = table_exists("qa", "dq_scores")
has_steps = table_exists("qa", "pipeline_steps")


# ===========================================================================
# PAGE 1: OVERVIEW (Default business-friendly landing screen)
# ===========================================================================
if page == "1. Overview":
    st.title("Overview")
    st.caption(
        "Executive summary of spreadsheet ingestion, data quality, and reconciliation health."
    )

    # Calculate business-friendly metrics from actual logs & tables (no hardcoded numbers)
    latest_files_df = pd.DataFrame()
    if has_ingest_log:
        latest_files_df, _ = safe_query(
            """
            SELECT filename, dataset, status, excel_rows_seen, blank_rows_skipped,
                   footer_rows_skipped, raw_rows_loaded, error_count, warning_count,
                   quarantine_reason, processed_at
            FROM _meta.file_ingestion_log
            QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
            """
        )

    files_received = int(len(latest_files_df)) if not latest_files_df.empty else int(run_row["files_discovered"])
    files_processed = (
        int(latest_files_df["status"].isin(["LOADED", "SKIPPED_UNCHANGED"]).sum())
        if not latest_files_df.empty
        else int(run_row["files_loaded"] + run_row["files_skipped_unchanged"])
    )
    files_rejected = (
        int(latest_files_df["status"].isin(["QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"]).sum())
        if not latest_files_df.empty
        else int(run_row["files_quarantined"])
    )

    records_accepted = 0
    for tbl_schema, tbl_name in [("marts", "dim_customers"), ("marts", "dim_products"), ("marts", "fct_sales")]:
        if table_exists(tbl_schema, tbl_name):
            cnt_df, _ = safe_query(f"SELECT COUNT(*) AS c FROM {tbl_schema}.{tbl_name}")
            if not cnt_df.empty:
                records_accepted += int(cnt_df.iloc[0]["c"])

    unresolved_issues = files_rejected
    if has_recon:
        bad_recon_df, _ = safe_query(
            "SELECT COUNT(*) AS c FROM qa.reconciliation_results WHERE run_id = ? AND NOT passed",
            (selected_run_id,),
        )
        if not bad_recon_df.empty:
            unresolved_issues += int(bad_recon_df.iloc[0]["c"])
    if table_exists("marts", "fct_sales_quarantine"):
        q_cnt_df, _ = safe_query("SELECT COUNT(*) AS c FROM marts.fct_sales_quarantine")
        if not q_cnt_df.empty:
            unresolved_issues += int(q_cnt_df.iloc[0]["c"])

    successful_runs = runs_df[runs_df["status"].isin(["SUCCESS", "SUCCESS_WITH_WARNINGS"])]
    last_success_ts = (
        pd.to_datetime(successful_runs.iloc[0]["finished_at"]).strftime("%Y-%m-%d %H:%M UTC")
        if not successful_runs.empty
        else "None recorded"
    )

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("Files Received", files_received)
    k2.metric("Files Processed", files_processed)
    k3.metric("Files Rejected", files_rejected)
    k4.metric("Records Accepted", f"{records_accepted:,}")
    k5.metric("Data Quality Index", f"{float(run_row['overall_dq_score']):.1f}%")
    k6.metric("Unresolved Issues", unresolved_issues)
    st.caption(f"**Last Successful Run:** {last_success_ts}")

    st.markdown("---")

    # Visual Execution Flow (uses REAL logged step records; never infers from later tables)
    st.subheader("Pipeline Execution Flow")
    step_names = ["File collection", "Validation", "Loading", "Transformation", "Reconciliation"]
    steps_df = pd.DataFrame()
    if has_steps:
        steps_df, _ = safe_query(
            "SELECT step_order, step_name, status, duration_seconds, retries, error_message, details "
            "FROM qa.pipeline_steps WHERE run_id = ? ORDER BY step_order",
            (selected_run_id,),
        )

    if steps_df.empty:
        st.info(
            "Step-level execution timing was not recorded for this older run. "
            "Run the pipeline again to capture live step statuses, durations, and error details."
        )
    else:
        flow_cols = st.columns(len(step_names))
        for idx, sname in enumerate(step_names):
            match = steps_df[steps_df["step_name"] == sname]
            with flow_cols[idx]:
                if match.empty:
                    st.markdown(f"**{idx + 1}. {sname}**")
                    st.caption("⚪ Not recorded")
                else:
                    srow = match.iloc[0]
                    st.markdown(f"**{idx + 1}. {sname}**")
                    st.markdown(_status_badge(srow["status"]))
                    st.caption(f"Duration: `{float(srow['duration_seconds']):.2f}s`")
                    if pd.notna(srow["error_message"]) and str(srow["error_message"]).strip():
                        st.error(str(srow["error_message"])[:140])
                    elif pd.notna(srow["details"]) and str(srow["details"]).strip():
                        st.caption(str(srow["details"]))

    st.markdown("---")

    # Run Comparison: Latest vs Previous Run
    st.subheader("Run Comparison (Latest vs Previous)")
    if len(runs_df) < 2:
        st.info("Only one pipeline run is recorded so far. Run the pipeline again to enable comparison.")
    else:
        cur = runs_df.iloc[0]
        prev = runs_df.iloc[1]
        comp_rows = [
            {
                "Metric": "Run ID",
                "Latest Run": cur["run_id"],
                "Previous Run": prev["run_id"],
                "Change": "—",
            },
            {
                "Metric": "Files Processed (Loaded + Skipped)",
                "Latest Run": int(cur["files_loaded"] + cur["files_skipped_unchanged"]),
                "Previous Run": int(prev["files_loaded"] + prev["files_skipped_unchanged"]),
                "Change": f"{int((cur['files_loaded'] + cur['files_skipped_unchanged']) - (prev['files_loaded'] + prev['files_skipped_unchanged'])):+d}",
            },
            {
                "Metric": "Raw Rows Loaded",
                "Latest Run": int(cur["total_raw_rows_loaded"]),
                "Previous Run": int(prev["total_raw_rows_loaded"]),
                "Change": f"{int(cur['total_raw_rows_loaded'] - prev['total_raw_rows_loaded']):+d}",
            },
            {
                "Metric": "Data Quality Index (%)",
                "Latest Run": f"{float(cur['overall_dq_score']):.2f}%",
                "Previous Run": f"{float(prev['overall_dq_score']):.2f}%",
                "Change": f"{float(cur['overall_dq_score'] - prev['overall_dq_score']):+.2f} pp",
            },
            {
                "Metric": "Reconciliation Status",
                "Latest Run": "Matched" if bool(cur["reconciliation_passed"]) else "Mismatch",
                "Previous Run": "Matched" if bool(prev["reconciliation_passed"]) else "Mismatch",
                "Change": "Unchanged"
                if bool(cur["reconciliation_passed"]) == bool(prev["reconciliation_passed"])
                else "Changed",
            },
            {
                "Metric": "Execution Duration (s)",
                "Latest Run": f"{float(cur['duration_seconds']):.2f}s",
                "Previous Run": f"{float(prev['duration_seconds']):.2f}s",
                "Change": f"{float(cur['duration_seconds'] - prev['duration_seconds']):+.2f}s",
            },
        ]
        st.dataframe(pd.DataFrame(comp_rows), use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 2: FILE MANAGEMENT (Summary + Drill-Down + Before/After + Downloads)
# ===========================================================================
elif page == "2. File Management":
    st.title("File Management")
    st.caption(
        "Inspect every Excel file received, review accepted vs rejected counts, "
        "and drill down into validation errors and warnings."
    )

    if not has_ingest_log:
        st.info("File ingestion logs are not available yet.")
        st.stop()

    files_df, err = safe_query(
        """
        SELECT filename, dataset, source_uri, item_id, etag, size_bytes, status,
               header_row_index, excel_rows_seen, blank_rows_skipped,
               footer_rows_skipped, raw_rows_loaded, merged_ranges_unmerged,
               error_count, warning_count, quarantine_reason, quarantined_path, processed_at
        FROM _meta.file_ingestion_log
        QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
        ORDER BY filename
        """
    )
    if err:
        st.error(err)
        st.stop()
    if files_df.empty:
        st.info("No files have been processed yet.")
        st.stop()

    def _friendly_status(raw_status: str) -> str:
        return {
            "LOADED": "Accepted",
            "SKIPPED_UNCHANGED": "Accepted (Unchanged)",
            "QUARANTINED": "Rejected",
            "SKIPPED_KNOWN_QUARANTINED": "Rejected (Unchanged)",
            "DELETED_SOURCE": "Deleted at source",
            "RENAMED_SOURCE": "Renamed at source",
            "UNMATCHED": "Unmatched",
        }.get(str(raw_status), str(raw_status))

    summary_table = pd.DataFrame(
        {
            "File": files_df["filename"],
            "Dataset": files_df["dataset"],
            "Records Loaded": files_df["raw_rows_loaded"].fillna(0).astype(int),
            "Status": files_df["status"].apply(_friendly_status),
            "Issue": files_df["quarantine_reason"].fillna("None").replace("", "None"),
        }
    )
    st.subheader("Received Files Overview")
    st.dataframe(summary_table, use_container_width=True, hide_index=True)

    # Downloads for rejected files & validation issues
    rejected_df = files_df[files_df["status"].isin(["QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"])]
    d1, d2 = st.columns(2)
    with d1:
        st.download_button(
            "Download Rejected Files Report (CSV)",
            data=_to_csv_bytes(rejected_df),
            file_name="rejected_files_report.csv",
            mime="text/csv",
            disabled=rejected_df.empty,
        )
    all_checks_df = pd.DataFrame()
    if has_file_checks:
        all_checks_df, _ = safe_query(
            """
            SELECT filename, dataset, passed, row_count, overall_null_rate,
                   duplicate_pk_rows, error_count, warning_count, quarantine_reason, issues_json, checked_at
            FROM qa.file_checks
            QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY checked_at DESC) = 1
            """
        )
    with d2:
        st.download_button(
            "Download Validation Issues Report (CSV)",
            data=_to_csv_bytes(all_checks_df),
            file_name="validation_issues_report.csv",
            mime="text/csv",
            disabled=all_checks_df.empty,
        )

    st.markdown("---")

    # File-level drill-down
    st.subheader("File Drill-Down")
    selected_file = st.selectbox("Select a file to inspect", options=files_df["filename"].tolist())
    frow = files_df[files_df["filename"] == selected_file].iloc[0]

    # Pull latest check record (even if file was skipped unchanged in the latest run)
    check_row = None
    if not all_checks_df.empty:
        cmatch = all_checks_df[all_checks_df["filename"] == selected_file]
        if not cmatch.empty:
            check_row = cmatch.iloc[0]

    # If the latest status is SKIPPED_UNCHANGED, also pull its last LOADED row counts
    last_loaded_row = None
    if frow["status"] in {"SKIPPED_UNCHANGED", "SKIPPED_KNOWN_QUARANTINED"}:
        hist_df, _ = safe_query(
            """
            SELECT excel_rows_seen, blank_rows_skipped, footer_rows_skipped,
                   raw_rows_loaded, error_count, warning_count, quarantine_reason, processed_at
            FROM _meta.file_ingestion_log
            WHERE filename = ? AND status IN ('LOADED', 'QUARANTINED')
            ORDER BY processed_at DESC LIMIT 1
            """,
            (selected_file,),
        )
        if not hist_df.empty:
            last_loaded_row = hist_df.iloc[0]

    rows_received = int(
        (last_loaded_row["excel_rows_seen"] if last_loaded_row is not None else frow["excel_rows_seen"]) or 0
    )
    blank_skipped = int(
        (last_loaded_row["blank_rows_skipped"] if last_loaded_row is not None else frow["blank_rows_skipped"]) or 0
    )
    footer_skipped = int(
        (last_loaded_row["footer_rows_skipped"] if last_loaded_row is not None else frow["footer_rows_skipped"]) or 0
    )
    rows_loaded = int(
        (last_loaded_row["raw_rows_loaded"] if last_loaded_row is not None else frow["raw_rows_loaded"]) or 0
    )
    rows_rejected_ingest = (
        max(rows_received - blank_skipped - footer_skipped, 0)
        if frow["status"] in {"QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"}
        else 0
    )

    c_left, c_right = st.columns(2)
    with c_left:
        st.markdown(f"**File Name:** `{frow['filename']}`")
        st.markdown(f"**Dataset Type:** `{frow['dataset']}`")
        st.markdown(f"**Status:** {_friendly_status(frow['status'])}")
        st.markdown(f"**Last Processed:** `{frow['processed_at']}`")
        st.markdown(f"**Source Location:** `{frow['source_uri']}`")
    with c_right:
        st.markdown(f"**Rows Received (Excel):** `{rows_received:,}`")
        st.markdown(f"**Blank / Footer Rows Skipped:** `{blank_skipped:,}` / `{footer_skipped:,}`")
        st.markdown(f"**Rows Accepted (Raw Load):** `{rows_loaded:,}`")
        st.markdown(f"**Rows Rejected at Ingestion:** `{rows_rejected_ingest:,}`")
        reason_txt = frow["quarantine_reason"] or (
            last_loaded_row["quarantine_reason"] if last_loaded_row is not None else None
        )
        st.markdown(f"**Rejection Reason:** {reason_txt or 'None'}")

    if check_row is not None and pd.notna(check_row["issues_json"]):
        issues_list = json.loads(check_row["issues_json"]) if check_row["issues_json"] else []
        if issues_list:
            st.markdown("**Validation Errors & Warnings**")
            st.dataframe(pd.DataFrame(issues_list), use_container_width=True, hide_index=True)
        else:
            st.success("No validation errors or warnings recorded for this file.")
    else:
        st.info("No detailed validation check output is available for this file.")

    st.markdown("---")

    # Before-and-after counts per dataset (Ingestion vs dbt Quarantine clearly separated)
    st.subheader("Before-and-After Row Counts by Dataset")
    st.caption(
        "Distinguishes whole-file **ingestion rejections** (schema contract breaches) "
        "from row-level **dbt quarantines** (business rule, duplicate, or referential integrity issues)."
    )
    ingest_hist_df, _ = safe_query(
        """
        SELECT filename, dataset, status, excel_rows_seen, blank_rows_skipped,
               footer_rows_skipped, raw_rows_loaded
        FROM _meta.file_ingestion_log
        WHERE status IN ('LOADED', 'QUARANTINED')
        QUALIFY ROW_NUMBER() OVER (PARTITION BY filename ORDER BY processed_at DESC) = 1
        """
    )
    ba_rows: list[dict[str, Any]] = []
    for ds_name, stg_tbl, mart_tbl in [
        ("customers", "stg_customers", "dim_customers"),
        ("products", "stg_products", "dim_products"),
        ("sales_transactions", "stg_sales", "fct_sales"),
    ]:
        ds_files = ingest_hist_df[ingest_hist_df["dataset"] == ds_name] if not ingest_hist_df.empty else pd.DataFrame()
        received = int(ds_files["excel_rows_seen"].fillna(0).sum()) if not ds_files.empty else 0
        blanks = int(ds_files["blank_rows_skipped"].fillna(0).sum()) if not ds_files.empty else 0
        footers = int(ds_files["footer_rows_skipped"].fillna(0).sum()) if not ds_files.empty else 0
        q_files = ds_files[ds_files["status"] == "QUARANTINED"] if not ds_files.empty else pd.DataFrame()
        ingest_rejected = (
            int(
                (q_files["excel_rows_seen"].fillna(0) - q_files["blank_rows_skipped"].fillna(0) - q_files["footer_rows_skipped"].fillna(0))
                .clip(lower=0)
                .sum()
            )
            if not q_files.empty
            else 0
        )
        raw_loaded = int(ds_files["raw_rows_loaded"].fillna(0).sum()) if not ds_files.empty else 0

        dbt_dup = 0
        dbt_invalid = 0
        mart_clean = 0
        if table_exists("staging", stg_tbl):
            d_df, _ = safe_query(
                f"""
                SELECT
                    SUM(CASE WHEN is_duplicate_pk THEN 1 ELSE 0 END) AS dups,
                    SUM(CASE WHEN NOT is_valid_row AND NOT is_duplicate_pk THEN 1 ELSE 0 END) AS invalids
                FROM staging.{stg_tbl}
                """
            )
            if not d_df.empty:
                dbt_dup = int(d_df.iloc[0]["dups"] or 0)
                dbt_invalid = int(d_df.iloc[0]["invalids"] or 0)
        if table_exists("marts", mart_tbl):
            m_df, _ = safe_query(f"SELECT COUNT(*) AS c FROM marts.{mart_tbl}")
            if not m_df.empty:
                mart_clean = int(m_df.iloc[0]["c"] or 0)

        ba_rows.append(
            {
                "Dataset": ds_name,
                "Rows Received (Excel)": received,
                "Blank Skipped": blanks,
                "Footer Skipped": footers,
                "Rejected at Ingestion (Bad Files)": ingest_rejected,
                "Loaded to Raw": raw_loaded,
                "dbt Duplicates Quarantined": dbt_dup,
                "dbt Invalid Rows Quarantined": dbt_invalid,
                "Clean Records in Mart": mart_clean,
            }
        )
    st.dataframe(pd.DataFrame(ba_rows), use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 3: DATA QUALITY (4 Dimensions + Explicit Formulas)
# ===========================================================================
elif page == "3. Data Quality":
    st.title("Data Quality")
    st.caption(
        "Dataset-level trust metrics measured on staging rows before clean mart filtering."
    )

    if not has_dq:
        st.info("Data quality scorecards have not been generated yet.")
        st.stop()

    dq_df, err = safe_query(
        """
        SELECT dataset, total_rows, completeness_score, uniqueness_score,
               validity_score, referential_integrity_score, overall_score
        FROM qa.dq_scores
        WHERE run_id = ?
        ORDER BY dataset
        """,
        (selected_run_id,),
    )
    if err:
        st.error(err)
        st.stop()
    if dq_df.empty:
        st.info("Data quality data is not available for this run.")
        st.stop()

    st.info(
        "**How scores are calculated (transparency note):** Each dataset's **Data Quality Index** is the "
        "**unweighted arithmetic mean** of the four dimension scores below "
        "`(Completeness + Uniqueness + Validity + Referential Integrity) / 4`. "
        "It should **not** be read as the percentage of rows with zero issues, because a single row "
        "can fail more than one dimension."
    )

    d1, d2, d3, d4 = st.columns(4)
    avg_comp = float(dq_df["completeness_score"].mean())
    avg_uniq = float(dq_df["uniqueness_score"].mean())
    avg_val = float(dq_df["validity_score"].mean())
    avg_ri = float(dq_df["referential_integrity_score"].mean())

    with d1:
        st.metric("Completeness", f"{avg_comp:.1f}%")
        st.progress(min(max(avg_comp / 100.0, 0.0), 1.0))
        st.caption(f"Are required values present? ({100 - avg_comp:.1f}% had missing required fields.)")
        st.caption("`100 × rows_with_all_required_fields / total_rows`")
    with d2:
        st.metric("Uniqueness", f"{avg_uniq:.1f}%")
        st.progress(min(max(avg_uniq / 100.0, 0.0), 1.0))
        st.caption(f"Are records free of duplicate IDs? ({100 - avg_uniq:.1f}% were duplicate keys.)")
        st.caption("`100 × non_duplicate_pk_rows / total_rows`")
    with d3:
        st.metric("Validity", f"{avg_val:.1f}%")
        st.progress(min(max(avg_val / 100.0, 0.0), 1.0))
        st.caption(f"Do values follow business rules? ({100 - avg_val:.1f}% broke one or more rules.)")
        st.caption("`100 × rows_passing_all_rules / total_rows`")
    with d4:
        st.metric("Referential Integrity", f"{avg_ri:.1f}%")
        st.progress(min(max(avg_ri / 100.0, 0.0), 1.0))
        st.caption(f"Do related keys exist? ({100 - avg_ri:.1f}% had missing parent keys.)")
        st.caption("`100 × rows_with_valid_fks / total_rows`")

    st.markdown("---")
    melted = dq_df.melt(
        id_vars=["dataset"],
        value_vars=[
            "completeness_score",
            "uniqueness_score",
            "validity_score",
            "referential_integrity_score",
        ],
        var_name="Dimension",
        value_name="Score (%)",
    )
    melted["Dimension"] = melted["Dimension"].str.replace("_score", "").str.replace("_", " ").str.title()
    fig = px.bar(
        melted,
        x="dataset",
        y="Score (%)",
        color="Dimension",
        barmode="group",
        range_y=[0, 105],
        title="Data Quality Dimensions by Dataset",
    )
    st.plotly_chart(fig, use_container_width=True)

    display_dq = dq_df.rename(
        columns={
            "dataset": "Dataset",
            "total_rows": "Rows Checked",
            "completeness_score": "Completeness (%)",
            "uniqueness_score": "Uniqueness (%)",
            "validity_score": "Validity (%)",
            "referential_integrity_score": "Referential Integrity (%)",
            "overall_score": "Quality Index (Mean %)",
        }
    )
    st.dataframe(display_dq, use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 4: RECONCILIATION (Matched / Within tolerance / Mismatch / Needs investigation)
# ===========================================================================
elif page == "4. Reconciliation":
    st.title("Reconciliation")
    st.caption(
        "Proves whether the rows and financial totals received from Excel match "
        "what is stored and transformed in the warehouse."
    )

    if not has_recon:
        st.info("Reconciliation data is not available for this run.")
        st.stop()

    recon_df, err = safe_query(
        """
        SELECT check_name, layer_pair, dataset, source_value, target_value,
               difference, tolerance, passed, details
        FROM qa.reconciliation_results
        WHERE run_id = ?
        ORDER BY check_name
        """,
        (selected_run_id,),
    )
    if err:
        st.error(err)
        st.stop()
    if recon_df.empty:
        st.info("Reconciliation data is not available for this run.")
        st.stop()

    recon_df["Status"] = [
        _classify_recon_status(bool(r["passed"]), float(r["difference"]), float(r["tolerance"]))
        for _, r in recon_df.iterrows()
    ]

    if (recon_df["Status"] == "Mismatch").any() or (recon_df["Status"] == "Needs investigation").any():
        st.error("One or more reconciliation checks require investigation.")
    elif (recon_df["Status"] == "Within tolerance").any():
        st.warning("All checks passed, with minor differences within configured tolerance.")
    else:
        st.success("All source-to-warehouse checks are **Matched** with zero variance.")

    display_recon = recon_df.rename(
        columns={
            "check_name": "Check",
            "layer_pair": "Layer Comparison",
            "dataset": "Dataset",
            "source_value": "Source",
            "target_value": "Warehouse",
            "difference": "Difference",
            "tolerance": "Tolerance",
            "details": "Breakdown",
        }
    )[["Check", "Layer Comparison", "Source", "Warehouse", "Difference", "Tolerance", "Status", "Breakdown"]]

    st.dataframe(display_recon, use_container_width=True, hide_index=True)

    st.download_button(
        "Download Reconciliation Report (CSV)",
        data=_to_csv_bytes(display_recon),
        file_name=f"reconciliation_{selected_run_id}.csv",
        mime="text/csv",
    )

    st.markdown("---")
    st.subheader("Quarantined Sales Rows (dbt Dead-Letter Audit)")
    if table_exists("marts", "fct_sales_quarantine"):
        quar_df, _ = safe_query(
            """
            SELECT transaction_id, transaction_date, customer_id, product_id,
                   quantity, unit_price, net_amount, dq_failure_reasons, _source_file, _row_num
            FROM marts.fct_sales_quarantine
            """
        )
        if quar_df.empty:
            st.success("Zero quarantined rows in the sales dead-letter table.")
        else:
            st.dataframe(quar_df, use_container_width=True, hide_index=True)
    else:
        st.info("The sales quarantine audit table has not been generated yet.")


# ===========================================================================
# PAGE 5: BUSINESS INSIGHTS
# ===========================================================================
elif page == "5. Business Insights":
    st.title("Business Insights")
    st.caption(
        "Commercial performance computed strictly from reconciled, verified warehouse marts."
    )

    if not table_exists("marts", "mart_daily_sales_summary"):
        st.info("The business mart has not been generated yet.")
        st.stop()

    summary_df, err = safe_query("SELECT * FROM marts.mart_daily_sales_summary")
    if err:
        st.error(err)
        st.stop()
    if summary_df.empty:
        st.info("The business mart is currently empty.")
        st.stop()

    total_rev = float(summary_df["total_net_revenue"].sum())
    total_profit = float(summary_df["total_gross_profit"].sum())
    total_orders = int(summary_df["transaction_count"].sum())
    total_units = int(summary_df["total_units_sold"].sum())

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Net Revenue", f"${total_rev:,.2f}")
    m2.metric("Gross Profit", f"${total_profit:,.2f}")
    m3.metric("Total Orders", f"{total_orders:,}")
    m4.metric("Units Sold", f"{total_units:,}")

    c1, c2 = st.columns(2)
    with c1:
        cat_rev = summary_df.groupby("product_category", as_index=False)["total_net_revenue"].sum()
        fig_cat = px.bar(
            cat_rev.sort_values("total_net_revenue", ascending=False),
            x="product_category",
            y="total_net_revenue",
            title="Revenue by Product Category",
            labels={"total_net_revenue": "Net Revenue ($)", "product_category": "Category"},
        )
        st.plotly_chart(fig_cat, use_container_width=True)
    with c2:
        reg_rev = summary_df.groupby("store_region", as_index=False)["total_net_revenue"].sum()
        fig_reg = px.bar(
            reg_rev.sort_values("total_net_revenue", ascending=False),
            x="store_region",
            y="total_net_revenue",
            title="Revenue by Region",
            labels={"total_net_revenue": "Net Revenue ($)", "store_region": "Region"},
        )
        st.plotly_chart(fig_reg, use_container_width=True)

    c3, c4 = st.columns(2)
    with c3:
        chan_rev = summary_df.groupby("channel", as_index=False)["total_net_revenue"].sum()
        fig_chan = px.pie(
            chan_rev,
            names="channel",
            values="total_net_revenue",
            title="Revenue Share by Sales Channel",
            hole=0.4,
        )
        st.plotly_chart(fig_chan, use_container_width=True)
    with c4:
        daily = summary_df.groupby("transaction_date", as_index=False)["total_net_revenue"].sum()
        fig_ts = px.line(
            daily,
            x="transaction_date",
            y="total_net_revenue",
            title="Daily Sales Trend",
            labels={"total_net_revenue": "Net Revenue ($)", "transaction_date": "Date"},
        )
        st.plotly_chart(fig_ts, use_container_width=True)

    st.subheader("Top-Performing Products")
    if table_exists("marts", "fct_sales") and table_exists("marts", "dim_products"):
        top_df, _ = safe_query(
            """
            SELECT
                p.product_id,
                p.product_name,
                p.category,
                COUNT(DISTINCT f.transaction_id) AS orders,
                SUM(f.quantity) AS units_sold,
                ROUND(SUM(f.net_amount), 2) AS net_revenue,
                ROUND(SUM(f.gross_profit), 2) AS gross_profit
            FROM marts.fct_sales f
            INNER JOIN marts.dim_products p ON f.product_id = p.product_id
            GROUP BY p.product_id, p.product_name, p.category
            ORDER BY net_revenue DESC
            LIMIT 10
            """
        )
        if not top_df.empty:
            st.dataframe(top_df, use_container_width=True, hide_index=True)
        else:
            st.info("No product sales records found yet.")
    else:
        st.info("Product performance tables have not been generated yet.")


# ===========================================================================
# PAGE 6: PIPELINE & ERROR LOGS (Technical view + Error Injection Audit subtab)
# ===========================================================================
elif page == "6. Pipeline & Error Logs":
    st.title("Pipeline & Error Logs")
    st.caption(
        "Technical execution logs, step durations, retry attempts, alerts, "
        "and engineering QA benchmarks."
    )

    tab_runs, tab_alerts, tab_qa = st.tabs(
        ["Run & Task History", "Alerts & Error Logs", "Technical Testing: Error Injection Audit"]
    )

    with tab_runs:
        st.subheader("Pipeline Run History")
        st.dataframe(runs_df, use_container_width=True, hide_index=True)
        st.download_button(
            "Download Pipeline Execution Report (CSV)",
            data=_to_csv_bytes(runs_df),
            file_name="pipeline_execution_report.csv",
            mime="text/csv",
        )

        st.subheader(f"Step Execution Details (`{selected_run_id}`)")
        if has_steps:
            steps_df, _ = safe_query(
                "SELECT step_order, step_name, status, duration_seconds, retries, "
                "error_message, details, started_at, finished_at "
                "FROM qa.pipeline_steps WHERE run_id = ? ORDER BY step_order",
                (selected_run_id,),
            )
            if not steps_df.empty:
                st.dataframe(steps_df, use_container_width=True, hide_index=True)
                failed_steps = steps_df[steps_df["status"] == "FAILED"]
                if not failed_steps.empty:
                    st.error(f"{len(failed_steps)} failed task(s) detected in this run.")
            else:
                st.info("No step-level execution records stored for this run.")
        else:
            st.info("Step execution logging table is not available yet.")

    with tab_alerts:
        st.subheader("Alert & Error Log Stream")
        if ALERTS_FILE.exists():
            raw_text = ALERTS_FILE.read_text(encoding="utf-8")
            entries = [json.loads(line) for line in raw_text.splitlines() if line.strip()]
            if entries:
                alerts_df = pd.DataFrame(entries).iloc[::-1]
                st.dataframe(alerts_df, use_container_width=True, hide_index=True)
                st.download_button(
                    "Download Alerts & Error Logs (JSONL)",
                    data=raw_text.encode("utf-8"),
                    file_name="pipeline_alerts.jsonl",
                    mime="application/json",
                )
            else:
                st.success("No alerts recorded.")
        else:
            st.info("No alert log file has been created yet.")

    with tab_qa:
        st.subheader("Automated dbt Test Summary")
        t1, t2 = st.columns(2)
        t1.metric("dbt Tests Passed", int(run_row["dbt_tests_passed"]))
        t2.metric("dbt Tests Failed", int(run_row["dbt_tests_failed"]))

        st.subheader("Error Injection Audit (Synthetic QA Benchmark)")
        if table_exists("qa", "error_detection_summary"):
            err_df, _ = safe_query(
                """
                SELECT error_id, error_type, target_file, expected_layer,
                       detected, detection_mechanism, description
                FROM qa.error_detection_summary
                WHERE run_id = ?
                ORDER BY error_id
                """,
                (selected_run_id,),
            )
            if not err_df.empty:
                caught = int(err_df["detected"].sum())
                total = len(err_df)
                st.metric("Injected Errors Caught", f"{caught} / {total}", f"{(caught / total) * 100:.1f}% detection rate")
                st.dataframe(err_df, use_container_width=True, hide_index=True)
            else:
                st.info("No error injection benchmark records found for this run.")
        else:
            st.info("Error injection audit table is not available yet.")
