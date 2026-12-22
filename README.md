# SharePoint-to-Warehouse Data Pipeline

> End-to-end data engineering pipeline that turns messy SharePoint Excel files into trusted, reconciled analytics — with automated validation, quarantine, Kimball modeling, and a client-friendly monitoring dashboard.

[![Python](https://img.shields.io/badge/Python-3.11+-blue.svg)](https://www.python.org/)
[![dbt](https://img.shields.io/badge/dbt-DuckDB-orange.svg)](https://www.getdbt.com/)
[![Airflow](https://img.shields.io/badge/Apache-Airflow-red.svg)](https://airflow.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B.svg)](https://streamlit.io/)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## Why This Project Exists

Many organizations still keep critical business data (sales, customers, products) in Excel files stored on SharePoint. These files are often messy:

- Merged title banners and shifted header rows
- Renamed or missing columns
- Mixed date formats and currency strings
- Trailing “TOTAL” rows
- Silent schema drift

At the same time, teams increasingly generate warehouse models quickly (sometimes with AI) without strong proof that rows or revenue were not dropped, duplicated, or corrupted.

This pipeline solves both problems.

---

## What It Does

1. **Ingests** Excel files from SharePoint (Microsoft Graph API) or a local folder
2. **Validates** every file against YAML schema contracts
3. **Quarantines** broken files with clear rejection reports + alerts
4. **Loads** clean data into DuckDB with full lineage
5. **Transforms** data into a Kimball star schema using dbt
6. **Reconciles** source → mart (row counts + revenue) automatically
7. **Monitors** everything through a Streamlit dashboard designed for both engineers and business users

**Results from the demo dataset:**
- Caught **19 of 19** deliberately injected errors across 7 files
- **44** dbt tests passing
- Zero unexplained row or revenue variance

---

## Architecture Overview

```text
SharePoint / Local Folder
        ↓
  Change Detection (SHA-256)
        ↓
  Messy Excel Parser
        ↓
  YAML Schema Contracts ──→ Quarantine + Alerts
        ↓
  DuckDB (raw → staging → marts)
        ↓
  dbt Kimball Models + Tests
        ↓
  Reconciliation + DQ Scoring
        ↓
  Streamlit Dashboard + Airflow Orchestration
