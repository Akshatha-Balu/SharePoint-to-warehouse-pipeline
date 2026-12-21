"""Streamlit monitoring dashboard for Pipeline Health, Data Quality, and Reconciliation."""

from __future__ import annotations

import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB = ROOT_DIR / "warehouse" / "analytics.duckdb"
DB_PATH = Path(os.getenv("DUCKDB_PATH", str(DEFAULT_DB)))
REPORTS_DIR = ROOT_DIR / "reports"
ALERTS_FILE = ROOT_DIR / "data" / "alerts" / "alerts.jsonl"

st.set_page_config(
    page_title="SharePoint-to-Warehouse DQ Dashboard",
    page_icon="🛡️",
    layout="wide",
)

st.title("SharePoint-to-Warehouse Pipeline Monitor")
st.caption(
    "Automated schema contract validation, quarantine tracking, dbt Kimball modeling, "
    "and source-to-mart reconciliation powered by DuckDB & Apache Airflow."
)

if not DB_PATH.exists():
    st.warning(
        f"Warehouse database not found at `{DB_PATH}`. Run:\n\n"
        "```bash\npython scripts/generate_sample_data.py\npython -m src.pipeline\n```"
    )
    st.stop()


@st.cache_data(ttl=15)
def load_table(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        return con.execute(sql).df()


runs_df = load_table("SELECT * FROM qa.pipeline_runs ORDER BY started_at DESC")
if runs_df.empty:
    st.info("No pipeline runs logged yet. Execute `python -m src.pipeline` first.")
    st.stop()

latest_run = runs_df.iloc[0]
selected_run_id = st.sidebar.selectbox(
    "Inspect Pipeline Run",
    options=runs_df["run_id"].tolist(),
    index=0,
)
run_row = runs_df[runs_df["run_id"] == selected_run_id].iloc[0]

st.sidebar.markdown("---")
st.sidebar.markdown(f"**Source Mode:** `{run_row['source_mode']}`")
st.sidebar.markdown(f"**Status:** `{run_row['status']}`")
st.sidebar.markdown(f"**Duration:** `{run_row['duration_seconds']:.2f}s`")
if st.sidebar.button("Refresh Metrics"):
    st.cache_data.clear()
    st.rerun()

# Top KPI Cards
k1, k2, k3, k4, k5, k6 = st.columns(6)
k1.metric("Files Discovered", int(run_row["files_discovered"]))
k2.metric("Files Loaded", int(run_row["files_loaded"]))
k3.metric("Files Quarantined", int(run_row["files_quarantined"]))
k4.metric("Overall DQ Score", f"{run_row['overall_dq_score']:.1f}%")
k5.metric(
    "dbt Tests Passed",
    f"{int(run_row['dbt_tests_passed'])} / {int(run_row['dbt_tests_passed'] + run_row['dbt_tests_failed'])}",
)
k6.metric(
    "Injected Errors Caught",
    f"{int(run_row['injected_errors_caught'])} / {int(run_row['injected_errors_total'])}",
)

st.markdown("---")

tab_overview, tab_quarantine, tab_recon, tab_errors, tab_marts = st.tabs(
    [
        "📊 DQ Scorecard & Runs",
        "🚧 File Validation & Quarantine",
        "⚖️ Reconciliation",
        "🎯 Error Injection Audit",
        "💼 Business Marts",
    ]
)

with tab_overview:
    dq_df = load_table(
        f"SELECT dataset, total_rows, completeness_score, uniqueness_score, "
        f"validity_score, referential_integrity_score, overall_score "
        f"FROM qa.dq_scores WHERE run_id = '{selected_run_id}' ORDER BY dataset"
    )
    if not dq_df.empty:
        col_a, col_b = st.columns([3, 2])
        with col_a:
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
                title="Data Quality Dimensions by Dataset (Raw Ingested Quality)",
            )
            st.plotly_chart(fig, use_container_width=True)
        with col_b:
            st.subheader("Scorecard Table")
            st.dataframe(dq_df, use_container_width=True, hide_index=True)

    st.subheader("Pipeline Run History")
    st.dataframe(
        runs_df[
            [
                "run_id",
                "status",
                "duration_seconds",
                "files_loaded",
                "files_skipped_unchanged",
                "files_quarantined",
                "total_raw_rows_loaded",
                "overall_dq_score",
                "reconciliation_passed",
            ]
        ],
        use_container_width=True,
        hide_index=True,
    )

with tab_quarantine:
    ingest_df = load_table(
        "SELECT filename, dataset, status, header_row_index, excel_rows_seen, "
        "blank_rows_skipped, footer_rows_skipped, raw_rows_loaded, "
        "merged_ranges_unmerged, error_count, warning_count, quarantine_reason, processed_at "
        "FROM _meta.file_ingestion_log ORDER BY processed_at DESC"
    )
    st.subheader("File Ingestion & Schema Contract Ledger")
    st.dataframe(ingest_df, use_container_width=True, hide_index=True)

    checks_df = load_table(
        "SELECT filename, dataset, passed, row_count, overall_null_rate, "
        "duplicate_pk_rows, error_count, warning_count, issues_json "
        "FROM qa.file_checks ORDER BY checked_at DESC LIMIT 20"
    )
    if not checks_df.empty:
        st.subheader("Contract Check Issue Details")
        chosen_file = st.selectbox("Select file to inspect issues", checks_df["filename"].unique().tolist())
        row_issues_raw = checks_df[checks_df["filename"] == chosen_file].iloc[0]["issues_json"]
        issues = json.loads(row_issues_raw) if row_issues_raw else []
        if issues:
            st.dataframe(pd.DataFrame(issues), use_container_width=True, hide_index=True)
        else:
            st.success("Zero contract issues reported for this file.")

    if ALERTS_FILE.exists():
        st.subheader("Recent Pipeline Alerts")
        lines = [json.loads(line) for line in ALERTS_FILE.read_text(encoding="utf-8").splitlines() if line.strip()]
        if lines:
            st.dataframe(pd.DataFrame(lines).tail(25).iloc[::-1], use_container_width=True, hide_index=True)

with tab_recon:
    recon_df = load_table(
        f"SELECT check_name, layer_pair, dataset, source_value, target_value, "
        f"difference, tolerance, passed, details "
        f"FROM qa.reconciliation_results WHERE run_id = '{selected_run_id}'"
    )
    passed_all = bool(recon_df["passed"].all()) if not recon_df.empty else False
    if passed_all:
        st.success("All source-to-mart reconciliation checks PASSED with zero unexplained rows or revenue variance.")
    else:
        st.error("One or more reconciliation checks FAILED. Review differences below.")
    st.dataframe(recon_df, use_container_width=True, hide_index=True)

    st.subheader("Quarantined Fact Rows (Dead-Letter Table: `marts.fct_sales_quarantine`)")
    quar_rows = load_table(
        "SELECT transaction_id, transaction_date, customer_id, product_id, quantity, "
        "unit_price, net_amount, dq_failure_reasons, _source_file, _row_num "
        "FROM marts.fct_sales_quarantine"
    )
    st.dataframe(quar_rows, use_container_width=True, hide_index=True)

with tab_errors:
    err_df = load_table(
        f"SELECT error_id, error_type, target_file, expected_layer, detected, "
        f"detection_mechanism, description "
        f"FROM qa.error_detection_summary WHERE run_id = '{selected_run_id}' ORDER BY error_id"
    )
    if not err_df.empty:
        caught = int(err_df["detected"].sum())
        total = len(err_df)
        st.metric("Detection Rate", f"{(caught / total) * 100:.1f}%", f"{caught} of {total} injected errors caught")
        st.dataframe(err_df, use_container_width=True, hide_index=True)
    else:
        st.info("No error injection manifest found for this run.")

with tab_marts:
    st.subheader("Clean Analytics Mart: `marts.mart_daily_sales_summary`")
    summary_df = load_table("SELECT * FROM marts.mart_daily_sales_summary")
    if not summary_df.empty:
        c1, c2 = st.columns(2)
        with c1:
            cat_rev = summary_df.groupby("product_category", as_index=False)["total_net_revenue"].sum()
            fig_cat = px.bar(
                cat_rev.sort_values("total_net_revenue", ascending=False),
                x="product_category",
                y="total_net_revenue",
                title="Net Revenue by Product Category",
                labels={"total_net_revenue": "Net Revenue ($)", "product_category": "Category"},
            )
            st.plotly_chart(fig_cat, use_container_width=True)
        with c2:
            reg_rev = summary_df.groupby(["store_region", "channel"], as_index=False)["total_net_revenue"].sum()
            fig_reg = px.bar(
                reg_rev,
                x="store_region",
                y="total_net_revenue",
                color="channel",
                title="Net Revenue by Region & Channel",
                labels={"total_net_revenue": "Net Revenue ($)", "store_region": "Region"},
            )
            st.plotly_chart(fig_reg, use_container_width=True)

        daily_trend = summary_df.groupby("transaction_date", as_index=False)["total_net_revenue"].sum()
        fig_ts = px.line(
            daily_trend,
            x="transaction_date",
            y="total_net_revenue",
            title="Daily Net Revenue Trend (Reconciled Clean Mart)",
        )
        st.plotly_chart(fig_ts, use_container_width=True)
        st.dataframe(summary_df.head(50), use_container_width=True, hide_index=True)
