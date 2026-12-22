"""Sales Data Health Center — 6-Page Business & Technical Streamlit Monitor.

Supports a sidebar toggle between:
- Business View (default): plain-language abstraction, green/yellow/red health banner,
  actionable file review guidance, business impact of held-back revenue, filtered sales
  charts, and downloadable leadership summaries. Technical details live inside expanders.
- Technical View: full validation codes, metadata fields, reconciliation breakdowns,
  step execution timings/retries, alerts stream, and Error Injection Audit benchmark.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from src.presentation import (  # noqa: E402
    compute_overall_health,
    humanize_file_status,
    humanize_issue_code,
    humanize_rejection_reason,
    next_action_for_status,
    summarize_latest_change,
)

DEFAULT_DB = ROOT_DIR / "warehouse" / "analytics.duckdb"
DB_PATH = Path(os.getenv("DUCKDB_PATH", str(DEFAULT_DB)))
ALERTS_FILE = ROOT_DIR / "data" / "alerts" / "alerts.jsonl"

st.set_page_config(
    page_title="Sales Data Health Center",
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
    if s in {"SUCCESS", "LOADED", "MATCHED", "PASS", "PASSED", "READY FOR REPORTING"}:
        return f"🟢 {status}"
    if s in {"WARNING", "SUCCESS_WITH_WARNINGS", "WITHIN TOLERANCE", "SKIPPED", "NEEDS REVIEW"}:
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


def _humanize_issues(issues_list: list[dict[str, Any]], business_mode: bool) -> pd.DataFrame:
    if not issues_list:
        return pd.DataFrame()
    df = pd.DataFrame(issues_list)
    if not business_mode:
        return df
    out = pd.DataFrame(
        {
            "Priority": df["severity"].map({"ERROR": "Action needed", "WARNING": "Review"}).fillna(df["severity"]),
            "Issue": df["code"].apply(humanize_issue_code),
            "Column": df.get("column", pd.Series([""] * len(df))).fillna("Whole file"),
            "Rows Affected": df.get("affected_rows", pd.Series([0] * len(df))).fillna(0).astype(int),
            "Explanation": df.get("message", pd.Series([""] * len(df))),
        }
    )
    return out


# ---------------------------------------------------------------------------
# Sidebar: View Mode Toggle + Navigation + Readiness Check
# ---------------------------------------------------------------------------
st.sidebar.title("Sales Data Health Center")
view_mode = st.sidebar.radio(
    "View Mode",
    options=["Business View", "Technical View"],
    index=0,
    help="Business View hides engineering jargon. Switch to Technical View for full diagnostics.",
)
is_business = view_mode == "Business View"

nav_options = (
    [
        "1. Overview",
        "2. Files Needing Review",
        "3. Data Quality",
        "4. Data Trust Checks",
        "5. Business Insights",
        "6. Activity & Error Logs",
    ]
    if is_business
    else [
        "1. Overview",
        "2. File Management",
        "3. Data Quality",
        "4. Reconciliation",
        "5. Business Insights",
        "6. Pipeline & Error Logs",
    ]
)
selected_nav = st.sidebar.radio("Navigation", options=nav_options, index=0)
page_num = selected_nav.split(".")[0]

if not DB_PATH.exists():
    st.title("Sales Data Health Center")
    st.warning(
        "No sales data has been loaded yet. Please run the data refresh process or contact the data team."
    )
    st.stop()

con_check = _connect()
if con_check is None:
    st.title("Sales Data Health Center")
    st.error("Unable to connect to the warehouse. Please contact the technical team.")
    st.stop()
con_check.close()

if not table_exists("qa", "pipeline_runs"):
    st.title("Sales Data Health Center")
    st.info("No data refresh runs have been recorded yet.")
    st.stop()

runs_df, runs_err = safe_query("SELECT * FROM qa.pipeline_runs ORDER BY started_at DESC")
if runs_err:
    st.error(runs_err)
    st.stop()
if runs_df.empty:
    st.title("Sales Data Health Center")
    st.info("No data refresh runs have been recorded yet.")
    st.stop()

# More intuitive run labels in Business View
run_labels = {
    row["run_id"]: (
        f"{pd.to_datetime(row['started_at']).strftime('%b %d, %Y %H:%M UTC')} — "
        + ("Healthy" if row["status"] == "SUCCESS" else "Review needed")
        if is_business
        else row["run_id"]
    )
    for _, row in runs_df.iterrows()
}
selected_run_id = st.sidebar.selectbox(
    "Select Refresh" if is_business else "Inspect Pipeline Run",
    options=runs_df["run_id"].tolist(),
    format_func=lambda rid: run_labels.get(rid, rid),
    index=0,
)
run_row = runs_df[runs_df["run_id"] == selected_run_id].iloc[0]
last_updated_str = pd.to_datetime(run_row["finished_at"]).strftime("%Y-%m-%d %H:%M UTC")

st.sidebar.markdown("---")
if is_business:
    st.sidebar.markdown(f"**Last Updated:** {last_updated_str}")
    st.sidebar.markdown(
        "**Overall Status:** "
        + ("🟢 Healthy" if run_row["status"] == "SUCCESS" else "🟡 Needs review")
    )
else:
    st.sidebar.markdown(f"**Source Mode:** `{run_row['source_mode']}`")
    st.sidebar.markdown(f"**Run Status:** {_status_badge(run_row['status'])}")
    st.sidebar.markdown(f"**Duration:** `{float(run_row['duration_seconds']):.2f}s`")
    st.sidebar.markdown(f"**Last Updated:** `{last_updated_str}`")

if st.sidebar.button("Refresh View"):
    st.cache_data.clear()
    st.rerun()

# Shared table-existence flags
has_ingest_log = table_exists("_meta", "file_ingestion_log")
has_file_checks = table_exists("qa", "file_checks")
has_recon = table_exists("qa", "reconciliation_results")
has_dq = table_exists("qa", "dq_scores")
has_steps = table_exists("qa", "pipeline_steps")


# ===========================================================================
# PAGE 1: OVERVIEW (Executive Health Banner + Plain-English KPIs + Flow + Trend)
# ===========================================================================
if page_num == "1":
    st.title("Sales Data Health Center")
    st.caption(
        "See how clean and complete your SharePoint sales data is — without the technical details."
        if is_business
        else "Executive & technical monitoring across ingestion, validation, modeling, and reconciliation."
    )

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

    failed_step_count = 0
    steps_df = pd.DataFrame()
    if has_steps:
        steps_df, _ = safe_query(
            "SELECT step_order, step_name, status, duration_seconds, retries, error_message, details "
            "FROM qa.pipeline_steps WHERE run_id = ? ORDER BY step_order",
            (selected_run_id,),
        )
        if not steps_df.empty:
            failed_step_count = int((steps_df["status"] == "FAILED").sum())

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

    # Green / Yellow / Red Health Banner
    level, headline, guidance = compute_overall_health(
        files_rejected=files_rejected,
        reconciliation_passed=bool(run_row["reconciliation_passed"]),
        dq_score=float(run_row["overall_dq_score"]),
        failed_steps=failed_step_count,
    )
    if level == "green":
        st.success(f"**{headline}** — {guidance}")
    elif level == "yellow":
        st.warning(f"**{headline}** — {guidance}")
    else:
        st.error(f"**{headline}** — {guidance}")

    # KPI Cards
    successful_runs = runs_df[runs_df["status"].isin(["SUCCESS", "SUCCESS_WITH_WARNINGS"])]
    last_success_ts = (
        pd.to_datetime(successful_runs.iloc[0]["finished_at"]).strftime("%b %d, %Y %H:%M UTC")
        if not successful_runs.empty
        else "None recorded"
    )

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("Files Received", files_received, help="Total distinct Excel files tracked from the source folder.")
    k2.metric("Files Processed", files_processed, help="Files that passed structural checks and are ready for reporting.")
    k3.metric("Files Needing Review" if is_business else "Files Rejected", files_rejected, help="Files held back because of missing columns, renamed tabs, or too many blanks.")
    k4.metric("Records Accepted", f"{records_accepted:,}", help="Clean customer, product, and sales records available in reports.")
    k5.metric("Data Trust Index" if is_business else "Data Quality Index", f"{float(run_row['overall_dq_score']):.1f}%", help="Unweighted mean of completeness, uniqueness, validity, and referential integrity.")
    k6.metric("Numbers Match?", "Yes" if bool(run_row["reconciliation_passed"]) else "No", help="Confirms every row and dollar from source files is accounted for.")
    st.caption(f"**Last Successful Refresh:** {last_success_ts} · **Unresolved Items:** {unresolved_issues:,}")

    # Plain-English "What changed since last time?"
    prev_dict = runs_df.iloc[1].to_dict() if len(runs_df) >= 2 else None
    st.info(f"**What changed since last time?** {summarize_latest_change(run_row.to_dict(), prev_dict)}")

    # Leadership Summary CSV download
    lead_summary = pd.DataFrame(
        [
            {
                "As Of (UTC)": last_updated_str,
                "Overall Health": headline,
                "Files Received": files_received,
                "Files Ready": files_processed,
                "Files Needing Review": files_rejected,
                "Records Accepted": records_accepted,
                "Data Trust Index (%)": round(float(run_row["overall_dq_score"]), 2),
                "All Numbers Match": "Yes" if bool(run_row["reconciliation_passed"]) else "No",
                "Unresolved Items": unresolved_issues,
            }
        ]
    )
    st.download_button(
        "Download Leadership Summary (CSV)",
        data=_to_csv_bytes(lead_summary),
        file_name="leadership_data_health_summary.csv",
        mime="text/csv",
    )

    st.markdown("---")

    # Visual Execution Flow (uses REAL logged step records; never infers from later tables)
    st.subheader("Data Refresh Progress" if is_business else "Pipeline Execution Flow")
    step_names = ["File collection", "Validation", "Loading", "Transformation", "Reconciliation"]
    business_step_names = {
        "File collection": "Find Files",
        "Validation": "Check Quality",
        "Loading": "Store Safely",
        "Transformation": "Clean & Organize",
        "Reconciliation": "Verify Totals",
    }

    if steps_df.empty:
        st.info(
            "Step-level timing was not recorded for this earlier refresh. "
            "Run a new refresh to see each stage's live status."
        )
    else:
        flow_cols = st.columns(len(step_names))
        for idx, sname in enumerate(step_names):
            match = steps_df[steps_df["step_name"] == sname]
            label = business_step_names[sname] if is_business else sname
            with flow_cols[idx]:
                st.markdown(f"**{idx + 1}. {label}**")
                if match.empty:
                    st.caption("⚪ Not recorded")
                else:
                    srow = match.iloc[0]
                    st.markdown(_status_badge(srow["status"]))
                    if not is_business:
                        st.caption(f"Duration: `{float(srow['duration_seconds']):.2f}s`")
                    if pd.notna(srow["error_message"]) and str(srow["error_message"]).strip():
                        if is_business:
                            st.caption("Needs review — see Files Needing Review.")
                        else:
                            st.error(str(srow["error_message"])[:140])
                    elif not is_business and pd.notna(srow["details"]) and str(srow["details"]).strip():
                        st.caption(str(srow["details"]))

    st.markdown("---")

    # Trust Score Trend across recent runs
    col_trend, col_comp = st.columns([3, 2])
    with col_trend:
        st.subheader("Data Trust Trend")
        trend_df = runs_df.sort_values("started_at").copy()
        trend_df["Refresh Date"] = pd.to_datetime(trend_df["started_at"]).dt.strftime("%m-%d %H:%M")
        fig_trend = px.line(
            trend_df,
            x="Refresh Date",
            y="overall_dq_score",
            markers=True,
            range_y=[80, 102],
            labels={"overall_dq_score": "Trust Index (%)"},
            title="Data Trust Index Across Recent Refreshes",
        )
        st.plotly_chart(fig_trend, use_container_width=True)

    with col_comp:
        st.subheader("Latest vs Previous")
        if len(runs_df) < 2:
            st.info("Run another refresh to compare changes over time.")
        else:
            cur = runs_df.iloc[0]
            prev = runs_df.iloc[1]
            comp_rows = [
                {
                    "Metric": "Files Processed",
                    "Latest": int(cur["files_loaded"] + cur["files_skipped_unchanged"]),
                    "Previous": int(prev["files_loaded"] + prev["files_skipped_unchanged"]),
                },
                {
                    "Metric": "New Rows Loaded",
                    "Latest": int(cur["total_raw_rows_loaded"]),
                    "Previous": int(prev["total_raw_rows_loaded"]),
                },
                {
                    "Metric": "Trust Index (%)",
                    "Latest": round(float(cur["overall_dq_score"]), 2),
                    "Previous": round(float(prev["overall_dq_score"]), 2),
                },
                {
                    "Metric": "Totals Match",
                    "Latest": "Yes" if bool(cur["reconciliation_passed"]) else "No",
                    "Previous": "Yes" if bool(prev["reconciliation_passed"]) else "No",
                },
            ]
            if not is_business:
                comp_rows.append(
                    {
                        "Metric": "Duration (s)",
                        "Latest": round(float(cur["duration_seconds"]), 2),
                        "Previous": round(float(prev["duration_seconds"]), 2),
                    }
                )
            st.dataframe(pd.DataFrame(comp_rows), use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 2: FILE MANAGEMENT / FILES NEEDING REVIEW
# ===========================================================================
elif page_num == "2":
    st.title("Files Needing Review" if is_business else "File Management")
    st.caption(
        "Review which spreadsheets are ready for reporting and which ones need fixing."
        if is_business
        else "Inspect every Excel file received, review accepted vs rejected counts, and drill down into validation issues."
    )

    if not has_ingest_log:
        st.info("No file records are available yet.")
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

    if is_business:
        summary_table = pd.DataFrame(
            {
                "File": files_df["filename"],
                "Data Type": files_df["dataset"].str.replace("_", " ").str.title(),
                "Status": files_df["status"].apply(humanize_file_status),
                "What Happened": files_df["quarantine_reason"].apply(humanize_rejection_reason),
                "Recommended Action": files_df["status"].apply(next_action_for_status),
            }
        )
    else:
        summary_table = pd.DataFrame(
            {
                "File": files_df["filename"],
                "Dataset": files_df["dataset"],
                "Records Loaded": files_df["raw_rows_loaded"].fillna(0).astype(int),
                "Status": files_df["status"],
                "Issue": files_df["quarantine_reason"].fillna("None").replace("", "None"),
            }
        )

    st.subheader("Uploaded Spreadsheets")
    st.dataframe(summary_table, use_container_width=True, hide_index=True)

    rejected_df = files_df[files_df["status"].isin(["QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"])]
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

    d1, d2 = st.columns(2)
    with d1:
        st.download_button(
            "Download Rejection Report (CSV)",
            data=_to_csv_bytes(rejected_df),
            file_name="rejected_files_report.csv",
            mime="text/csv",
            disabled=rejected_df.empty,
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
    st.subheader("File Details")
    selected_file = st.selectbox("Select a file to inspect", options=files_df["filename"].tolist())
    frow = files_df[files_df["filename"] == selected_file].iloc[0]

    check_row = None
    if not all_checks_df.empty:
        cmatch = all_checks_df[all_checks_df["filename"] == selected_file]
        if not cmatch.empty:
            check_row = cmatch.iloc[0]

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
    reason_txt = frow["quarantine_reason"] or (
        last_loaded_row["quarantine_reason"] if last_loaded_row is not None else None
    )

    c_left, c_right = st.columns(2)
    with c_left:
        st.markdown(f"**File Name:** `{frow['filename']}`")
        st.markdown(f"**Dataset Type:** `{frow['dataset'].replace('_', ' ').title() if is_business else frow['dataset']}`")
        st.markdown(f"**Status:** {humanize_file_status(frow['status']) if is_business else frow['status']}")
        st.markdown(f"**Last Checked:** `{frow['processed_at']}`")
    with c_right:
        st.markdown(f"**Rows Received:** `{rows_received:,}`")
        st.markdown(f"**Rows Accepted:** `{rows_loaded:,}`")
        st.markdown(f"**Rows Held Back (Ingestion):** `{rows_rejected_ingest:,}`")
        st.markdown(f"**Reason:** {humanize_rejection_reason(reason_txt) if is_business else (reason_txt or 'None')}")

    if frow["status"] in {"QUARANTINED", "SKIPPED_KNOWN_QUARANTINED"}:
        st.warning(f"**Next step:** {next_action_for_status(frow['status'])}")

    if check_row is not None and pd.notna(check_row["issues_json"]):
        issues_list = json.loads(check_row["issues_json"]) if check_row["issues_json"] else []
        if issues_list:
            st.markdown("**Checks Flagged**")
            st.dataframe(_humanize_issues(issues_list, is_business), use_container_width=True, hide_index=True)
        else:
            st.success("All checks passed for this file.")

    # Technical file metadata tucked inside an expander for Business View
    def _render_tech_meta() -> None:
        st.write(
            {
                "source_uri": frow["source_uri"],
                "item_id": frow["item_id"],
                "etag": frow["etag"],
                "header_row_index": frow["header_row_index"],
                "blank_rows_skipped": blank_skipped,
                "footer_rows_skipped": footer_skipped,
                "merged_ranges_unmerged": frow["merged_ranges_unmerged"],
                "quarantined_path": frow["quarantined_path"],
            }
        )

    if is_business:
        with st.expander("Show technical details"):
            _render_tech_meta()
    else:
        st.markdown("**Technical Metadata**")
        _render_tech_meta()

    st.markdown("---")
    st.subheader("Before-and-After Row Counts by Dataset")
    st.caption(
        "Clearly separates whole-file **ingestion rejections** from row-level **transformation quarantines**."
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
                "Dataset": ds_name.replace("_", " ").title() if is_business else ds_name,
                "Rows Received": received,
                "Blank Skipped": blanks,
                "Footer Skipped": footers,
                "Rejected at Ingestion": ingest_rejected,
                "Loaded to Warehouse": raw_loaded,
                "Duplicates Held Back": dbt_dup,
                "Invalid Rows Held Back": dbt_invalid,
                "Clean Records in Reports": mart_clean,
            }
        )
    st.dataframe(pd.DataFrame(ba_rows), use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 3: DATA QUALITY (4 Dimensions + Explicit Formulas)
# ===========================================================================
elif page_num == "3":
    st.title("Data Quality")
    st.caption(
        "How trustworthy your incoming data is across four simple dimensions."
        if is_business
        else "Dataset-level trust metrics measured on staging rows before clean mart filtering."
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
        st.info("Data quality data is not available for this refresh.")
        st.stop()

    st.info(
        "**How this index is calculated:** Each dataset's **Quality Index** is the unweighted average "
        "of the four dimensions below `(Completeness + Uniqueness + Validity + Referential Integrity) / 4`. "
        "It should **not** be read as the percentage of completely error-free records, because a single "
        "record can fail more than one check."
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
        st.caption(f"Are records free of duplicate IDs? ({100 - avg_uniq:.1f}% were duplicates.)")
        st.caption("`100 × non_duplicate_pk_rows / total_rows`")
    with d3:
        st.metric("Validity", f"{avg_val:.1f}%")
        st.progress(min(max(avg_val / 100.0, 0.0), 1.0))
        st.caption(f"Do values follow business rules? ({100 - avg_val:.1f}% broke a rule.)")
        st.caption("`100 × rows_passing_all_rules / total_rows`")
    with d4:
        st.metric("Referential Integrity", f"{avg_ri:.1f}%")
        st.progress(min(max(avg_ri / 100.0, 0.0), 1.0))
        st.caption(f"Do related keys exist? ({100 - avg_ri:.1f}% referenced missing records.)")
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
# PAGE 4: DATA TRUST CHECKS / RECONCILIATION
# ===========================================================================
elif page_num == "4":
    st.title("Data Trust Checks" if is_business else "Reconciliation")
    st.caption(
        "Every row and every dollar from the source files is accounted for in the final reports."
        if is_business
        else "Proves source-to-warehouse row and revenue parity across all pipeline layers."
    )

    # Surface business impact of quarantined sales rows
    held_rows = 0
    held_rev = 0.0
    quar_df = pd.DataFrame()
    if table_exists("marts", "fct_sales_quarantine"):
        quar_df, _ = safe_query(
            """
            SELECT transaction_id, transaction_date, customer_id, product_id,
                   quantity, unit_price, net_amount, dq_failure_reasons, _source_file, _row_num
            FROM marts.fct_sales_quarantine
            """
        )
        if not quar_df.empty:
            held_rows = int(len(quar_df))
            held_rev = float(quar_df["net_amount"].fillna(0).sum())

    if not has_recon:
        st.info("Reconciliation data is not available for this refresh.")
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
        st.info("Reconciliation data is not available for this refresh.")
        st.stop()

    recon_df["Status"] = [
        _classify_recon_status(bool(r["passed"]), float(r["difference"]), float(r["tolerance"]))
        for _, r in recon_df.iterrows()
    ]

    if (recon_df["Status"] == "Mismatch").any() or (recon_df["Status"] == "Needs investigation").any():
        st.error("Some totals did not match and need investigation.")
    elif (recon_df["Status"] == "Within tolerance").any():
        st.warning("All checks passed, with minor differences within configured tolerance.")
    else:
        st.success(
            "All source-to-report totals **Matched** with **$0.00** unexplained difference."
        )

    b1, b2, b3 = st.columns(3)
    b1.metric("Checks Matched", f"{int(recon_df['passed'].sum())} / {len(recon_df)}")
    b2.metric("Sales Rows Held Back", f"{held_rows:,}", help="Rows excluded from clean reporting due to missing/invalid data or duplicates.")
    b3.metric("Revenue Held Back for Review", f"${held_rev:,.2f}", help="Total sales value retained safely in the review table rather than silently dropped.")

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

    st.download_button(
        "Download Reconciliation Report (CSV)",
        data=_to_csv_bytes(display_recon),
        file_name=f"reconciliation_{selected_run_id}.csv",
        mime="text/csv",
    )

    if is_business:
        issues_only = display_recon[display_recon["Status"].isin(["Mismatch", "Needs investigation"])]
        if not issues_only.empty:
            st.subheader("Checks Needing Attention")
            st.dataframe(issues_only, use_container_width=True, hide_index=True)
        with st.expander("Show full technical reconciliation breakdown"):
            st.dataframe(display_recon, use_container_width=True, hide_index=True)
    else:
        st.dataframe(display_recon, use_container_width=True, hide_index=True)

    st.markdown("---")
    st.subheader("Sales Rows Held Back for Review")
    if quar_df.empty:
        st.success("Zero held-back rows.")
    else:
        if is_business:
            with st.expander(f"Inspect {len(quar_df)} held-back sales row(s) (${held_rev:,.2f})"):
                st.dataframe(quar_df, use_container_width=True, hide_index=True)
        else:
            st.dataframe(quar_df, use_container_width=True, hide_index=True)


# ===========================================================================
# PAGE 5: BUSINESS INSIGHTS (Interactive Filters + Clean Charts)
# ===========================================================================
elif page_num == "5":
    st.title("Business Insights")
    st.caption("Trusted sales performance calculated only from verified, clean records.")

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

    summary_df["transaction_date"] = pd.to_datetime(summary_df["transaction_date"])

    # Interactive filters
    with st.expander("Filter insights", expanded=True):
        f1, f2, f3, f4 = st.columns(4)
        min_d = summary_df["transaction_date"].min().date()
        max_d = summary_df["transaction_date"].max().date()
        with f1:
            date_range = st.date_input("Date Range", value=(min_d, max_d), min_value=min_d, max_value=max_d)
        with f2:
            regions = sorted(summary_df["store_region"].dropna().unique().tolist())
            sel_regions = st.multiselect("Region", options=regions, default=regions)
        with f3:
            cats = sorted(summary_df["product_category"].dropna().unique().tolist())
            sel_cats = st.multiselect("Category", options=cats, default=cats)
        with f4:
            chans = sorted(summary_df["channel"].dropna().unique().tolist())
            sel_chans = st.multiselect("Channel", options=chans, default=chans)

    if isinstance(date_range, (list, tuple)) and len(date_range) == 2:
        start_d, end_d = date_range
    else:
        start_d, end_d = min_d, max_d

    filtered = summary_df[
        (summary_df["transaction_date"].dt.date >= start_d)
        & (summary_df["transaction_date"].dt.date <= end_d)
        & (summary_df["store_region"].isin(sel_regions))
        & (summary_df["product_category"].isin(sel_cats))
        & (summary_df["channel"].isin(sel_chans))
    ]
    if filtered.empty:
        st.warning("No sales records match the selected filters. Try widening the date range or selections.")
        st.stop()

    total_rev = float(filtered["total_net_revenue"].sum())
    total_profit = float(filtered["total_gross_profit"].sum())
    total_orders = int(filtered["transaction_count"].sum())
    total_units = int(filtered["total_units_sold"].sum())

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Net Revenue", f"${total_rev:,.2f}")
    m2.metric("Gross Profit", f"${total_profit:,.2f}")
    m3.metric("Total Orders", f"{total_orders:,}")
    m4.metric("Units Sold", f"{total_units:,}")

    c1, c2 = st.columns(2)
    with c1:
        cat_rev = filtered.groupby("product_category", as_index=False)["total_net_revenue"].sum()
        fig_cat = px.bar(
            cat_rev.sort_values("total_net_revenue", ascending=False),
            x="product_category",
            y="total_net_revenue",
            title="Net Revenue by Category",
            labels={"total_net_revenue": "Net Revenue ($)", "product_category": "Category"},
        )
        st.plotly_chart(fig_cat, use_container_width=True)
    with c2:
        reg_rev = filtered.groupby(["store_region", "channel"], as_index=False)["total_net_revenue"].sum()
        fig_reg = px.bar(
            reg_rev,
            x="store_region",
            y="total_net_revenue",
            color="channel",
            title="Revenue by Region & Channel",
            labels={"total_net_revenue": "Net Revenue ($)", "store_region": "Region"},
        )
        st.plotly_chart(fig_reg, use_container_width=True)

    c3, c4 = st.columns(2)
    with c3:
        chan_rev = filtered.groupby("channel", as_index=False)["total_net_revenue"].sum()
        fig_chan = px.pie(
            chan_rev,
            names="channel",
            values="total_net_revenue",
            title="Revenue Share by Sales Channel",
            hole=0.4,
        )
        st.plotly_chart(fig_chan, use_container_width=True)
    with c4:
        daily = filtered.groupby("transaction_date", as_index=False)["total_net_revenue"].sum()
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
            WHERE f.store_region IN (SELECT UNNEST(?::VARCHAR[]))
              AND p.category IN (SELECT UNNEST(?::VARCHAR[]))
              AND f.channel IN (SELECT UNNEST(?::VARCHAR[]))
              AND f.transaction_date BETWEEN ? AND ?
            GROUP BY p.product_id, p.product_name, p.category
            ORDER BY net_revenue DESC
            LIMIT 10
            """,
            (sel_regions, sel_cats, sel_chans, str(start_d), str(end_d)),
        )
        if not top_df.empty:
            st.dataframe(top_df, use_container_width=True, hide_index=True)
        else:
            st.info("No product sales match the current filters.")
    else:
        st.info("Product performance tables have not been generated yet.")


# ===========================================================================
# PAGE 6: ACTIVITY & ERROR LOGS / PIPELINE & ERROR LOGS
# ===========================================================================
elif page_num == "6":
    st.title("Activity & Error Logs" if is_business else "Pipeline & Error Logs")
    st.caption(
        "Refresh history, notifications, and downloadable execution logs. "
        "Switch to Technical View for QA testing benchmarks."
        if is_business
        else "Technical execution logs, step durations, retry attempts, alerts, and synthetic QA benchmarks."
    )

    tabs = (
        ["Refresh History", "Notifications"]
        if is_business
        else ["Run & Task History", "Alerts & Error Logs", "Technical Testing: Error Injection Audit"]
    )
    tab_objs = st.tabs(tabs)

    with tab_objs[0]:
        st.subheader("Pipeline Run History" if not is_business else "Recent Data Refreshes")
        st.dataframe(runs_df, use_container_width=True, hide_index=True)
        st.download_button(
            "Download Pipeline Execution Report (CSV)",
            data=_to_csv_bytes(runs_df),
            file_name="pipeline_execution_report.csv",
            mime="text/csv",
        )

        st.subheader("Step Execution Details")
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
                st.info("No step-level execution records stored for this refresh.")
        else:
            st.info("Step execution logging table is not available yet.")

    with tab_objs[1]:
        st.subheader("Recent Alerts & Notifications")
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

    if not is_business:
        with tab_objs[2]:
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
                    st.metric(
                        "Injected Errors Caught",
                        f"{caught} / {total}",
                        f"{(caught / total) * 100:.1f}% detection rate",
                    )
                    st.dataframe(err_df, use_container_width=True, hide_index=True)
                else:
                    st.info("No error injection benchmark records found for this run.")
            else:
                st.info("Error injection audit table is not available yet.")
