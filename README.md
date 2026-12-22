# SharePoint-to-Warehouse Data Engineering Pipeline

> End-to-end, contract-driven data engineering pipeline that ingests messy SharePoint Excel workbooks, validates schemas with automated quarantine & alerts, models a Kimball star schema in **dbt**, orchestrates runs via **Apache Airflow**, reconciles source-to-mart totals automatically, and monitors health through a **Streamlit** dashboard.

[![CI](https://github.com/Akshatha-Balu/sharepoint-to-warehouse-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Akshatha-Balu/sharepoint-to-warehouse-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-1.3-FFF000?logo=duckdb&logoColor=black)
![dbt](https://img.shields.io/badge/dbt--core-1.9-FF694B?logo=dbt&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.68-FF4B4B?logo=streamlit&logoColor=white)

---

## Why This Project Exists

Two real-world pain points keep surfacing in data engineering teams (and consulting engagements like **Thorogood**):

1. **Messy SharePoint Spreadsheets:** Critical business data lives in manually edited `.xlsx` files with merged title banners, shifted header rows, renamed columns, currency strings, mixed date formats, and trailing `"TOTAL"` rows — behind Microsoft Graph API authentication.
2. **Unverifiable Warehouse Models:** Teams increasingly generate SQL/dbt models quickly (including with AI) without automated reconciliation proving that rows or revenue weren't silently dropped, duplicated, or corrupted.

This repository addresses **both** with a single, reproducible, consulting-grade pipeline that runs **locally with zero paid cloud accounts**, while shipping production-ready **Microsoft Graph API** and **Airflow in Docker** implementations.

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Source Layer"]
        SP["SharePoint Document Library<br/>(Microsoft Graph API + MSAL)"]
        LOC["Local Incoming Folder<br/>(data/incoming/*.xlsx)"]
    end

    subgraph Ingest["Ingestion & Validation (Python)"]
        META_CHK["Metadata Check<br/>(eTag · cTag · Modified · Size)"]
        HASH["SHA-256 Confirmation<br/>(Download Changed Files Only)"]
        PARSE["Messy Excel Parser<br/>(Unmerge · Header Detect · Strip Totals)"]
        CONTRACT["YAML Schema Contracts<br/>(Types · Null Rates · Bounds · Aliases)"]
        QUAR["Quarantine Folder<br/>(JSON Rejection Report + Alerts)"]
    end

    subgraph Warehouse["Warehouse (DuckDB / Snowflake-Ready)"]
        RAW["raw.* (VARCHAR Fidelity + Lineage)"]
        STG["staging.* (dbt Cleaned & DQ Flagged)"]
        MARTS["marts.* (Kimball Star Schema)<br/>dim_customers · dim_products · dim_date<br/>fct_sales · mart_daily_sales_summary"]
        DEAD["marts.fct_sales_quarantine<br/>(Dead-Letter Row Audit)"]
        QA["qa.* & _meta.*<br/>Run History · DQ Scores · Reconciliation"]
    end

    subgraph Ops["Orchestration & Monitoring"]
        AF["Apache Airflow (Docker)"]
        ST["Streamlit DQ Dashboard"]
    end

    SP --> META_CHK
    LOC --> META_CHK
    META_CHK -.->|Unchanged Metadata| SKIP["Skip Before Download"]
    META_CHK -->|New / Possibly Changed| HASH
    HASH -.->|Same SHA-256| SKIP2["Skip Reload (Idempotent)"]
    HASH -->|Confirmed Changed| PARSE
    PARSE --> CONTRACT
    CONTRACT -->|Schema Breach| QUAR
    CONTRACT -->|Valid Structure| RAW
    RAW --> STG
    STG -->|Valid Rows| MARTS
    STG -->|Flagged / Dup Rows| DEAD
    MARTS --> QA
    DEAD --> QA
    RAW --> QA
    AF -.->|Orchestrates| Ingest
    AF -.->|Orchestrates| STG
    QA --> ST
    MARTS --> ST
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for full layer design, idempotency guarantees, DuckDB-to-Snowflake migration notes, and how to scale to 500+ spreadsheets.

---

## Measured Verification Results

Results from our verified end-to-end execution (`scripts/generate_sample_data.py` → `python -m src.pipeline`):

| Metric | Measured Value |
| :--- | :---: |
| **Files Discovered** | `7` (4 messy valid-structure + 3 contract-breaking) |
| **Files Loaded into `raw.*`** | `4` (`394` rows; row-4 shifted headers detected, merged banners unmerged, footer `"TOTAL"` rows stripped) |
| **Files Quarantined (`data/quarantine/`)** | `3` (missing required column, wrong sheet name, excessive null rate) |
| **Injected Errors Caught** | **`19 / 19` (100%)** |
| **dbt Automated Tests** | **`44 passed / 0 failed`** (`unique`, `not_null`, `relationships`, `accepted_values`, + 4 custom singular reconciliation tests) |
| **Overall Raw Data Quality Score** | **`96.03%`** (`customers`: 97.1%, `products`: 97.6%, `sales_transactions`: 93.5%) |
| **Excel → Raw Row Reconciliation** | **`PASS` (`0` unexplained rows across all 4 files)** |
| **Raw → Mart + Quarantine Reconciliation** | **`PASS` (`51/51` customers, `41/41` products, `302/302` sales)** |
| **Revenue Parity (Staging → Fact + Quarantine)** | **`PASS` (`$100,580.62` = `$100,580.62`, diff `$0.00`)** |
| **Summary Mart Parity (`fct_sales` → Daily Mart)** | **`PASS` (`$88,891.60` = `$88,891.60`, diff `$0.00`)** |
| **Unit & Integration Tests (`pytest`)** | **`30 passed`** (parser, quarantine, metadata-first change detection, currency, dates, PK/FK, schema drift, DB rollback, SharePoint auth/401/403/429/5xx/timeouts, token refresh, download retries, truncation, deleted/renamed files, business-view presentation helpers) |
| **Linter (`ruff`)** | **`All checks passed`** |

> **Idempotency verified:** Re-running `python -m src.pipeline` compares stored `eTag`/`cTag`/`lastModifiedDateTime`/`size` **before** downloading; files with changed metadata are downloaded once and confirmed via SHA-256, resulting in **zero duplicate rows**.

## What's New (`improvements` Branch)

- **Metadata-first SharePoint change detection:** `list_files()` fetches Graph metadata only (`item_id`, `eTag`, `cTag`, `lastModifiedDateTime`, `size`) and skips unchanged files before downloading. SHA-256 confirms genuine content changes post-download.
- **Hardened SharePoint connector:** MSAL token-expiry tracking with single refresh-and-retry on `401`, separate download retry/backoff honoring `Retry-After` on `429`, request/download timeouts, truncated-download size checks via `.part` temp files, `filename` + `item_id` in every failure log, and deleted/renamed source file tracking (`DELETED_SOURCE`, `RENAMED_SOURCE`).
- **Real pipeline step execution logs (`qa.pipeline_steps`):** Persists actual status, duration, retries, and errors for `File collection`, `Validation`, `Loading`, `Transformation`, and `Reconciliation`.
- **Six-page Sales Data Health Center (`dashboard/app.py`)** with a **Business View (default) / Technical View** toggle:
  1. **Overview** — green/yellow/red health banner, plain-language KPIs, *"What changed since last time?"*, trust score trend, Leadership Summary CSV export, real step execution flow, latest-vs-previous run comparison.
  2. **Files Needing Review / File Management** — plain-language statuses & next actions, file-level drill-down (technical metadata inside expandable section), before-and-after dataset row counts, CSV downloads.
  3. **Data Quality** — Completeness, Uniqueness, Validity, and Referential Integrity with exact formulas and transparency note.
  4. **Data Trust Checks / Reconciliation** — business impact of held-back sales revenue, `Matched` / `Within tolerance` / `Mismatch` / `Needs investigation` statuses + downloadable report.
  5. **Business Insights** — interactive filters (date range, region, category, channel), revenue & profit KPIs, category/region/channel charts, daily trend, and top-performing products.
  6. **Activity & Error Logs / Pipeline & Error Logs** — run history, step timings/errors, downloadable alerts/logs, and **Technical Testing: Error Injection Audit** subtab (visible in Technical View).
- **Client-friendly onboarding & pitch guide:** [docs/CLIENT_OVERVIEW.md](docs/CLIENT_OVERVIEW.md) includes a jargon-free overview and a 1-page *"How to add a new spreadsheet source"* guide.
- **Expanded test suite:** **30 passing tests** across `test_pipeline.py`, `test_change_detection.py`, `test_validation_and_failures.py`, `test_sharepoint_reliability.py`, and `test_presentation.py`.

## Run the Demo in 5 Minutes

```bash
python scripts/generate_sample_data.py
python -m src.pipeline
streamlit run dashboard/app.py
```

Open `http://localhost:8501` — starts in **Business View** for non-technical stakeholders; toggle **Technical View** in the sidebar for raw codes, metadata, and QA benchmarks.

### Resume Bullet (Verified Metrics)

> *"Built an end-to-end SharePoint-to-warehouse data pipeline (Python, Microsoft Graph API, DuckDB, dbt, Airflow, Streamlit) that ingests messy Excel files with YAML schema contracts, automated quarantine, Kimball modeling, and source-to-mart reconciliation—catching **19 of 19 injected errors across 7 files** with **44 passing dbt tests** and zero unexplained row or revenue variance."*

---

## Tech Stack & Design Decisions

| Component | Tool | Why Chosen |
| :--- | :--- | :--- |
| **Ingestion Connectors** | Python + MSAL / Microsoft Graph API + Local Adapter | Swappable `BaseSourceConnector` interface enables zero-cloud local testing and production SharePoint integration. |
| **Change Detection** | SHA-256 content hash + `_meta.file_ingestion_log` | Detects true content edits (more reliable than modified timestamps alone) for idempotent reruns. |
| **Messy Excel Parsing** | `openpyxl` + `pandas` | Unmerges banner cells, auto-detects shifted header rows, maps header aliases, strips blank/footer `"TOTAL"` rows with exact row accounting. |
| **Schema Contracts** | YAML + Pydantic (`config/contracts/*.yml`) | Config-driven onboarding—add a new spreadsheet without modifying pipeline code. |
| **Warehouse** | DuckDB (`warehouse/analytics.duckdb`) | Zero-setup single-file analytical warehouse; dbt profile swaps cleanly to Snowflake in production. |
| **Modeling & Tests** | dbt Core (`dbt-duckdb`) | Kimball star schema (`dim_customers`, `dim_products`, `dim_date`, `fct_sales`, `mart_daily_sales_summary`) + `fct_sales_quarantine` dead-letter table + 44 automated tests. |
| **Orchestration** | Apache Airflow 2.10 in Docker | Daily DAG with retries, exponential backoff, failure callbacks, and run history. |
| **Monitoring** | Streamlit + Plotly (`dashboard/app.py`) | Executive view of pipeline health, quarantine diagnostics, reconciliation parity, DQ scores, and sales marts. |
| **CI & Quality** | pytest + Ruff + GitHub Actions | Automated linting, unit tests, and end-to-end pipeline verification on push. |

---

## Project Structure

```text
sharepoint-to-warehouse-pipeline/
├── config/
│   ├── pipeline_config.yml          # Global pipeline, tolerance & alerting config
│   └── contracts/                   # YAML schema contracts per spreadsheet
│       ├── customers.yml
│       ├── products.yml
│       └── sales_transactions.yml
├── src/
│   ├── config.py                    # Pydantic settings & contract loader
│   ├── pipeline.py                  # End-to-end CLI & Airflow-callable runner
│   ├── ingestion/
│   │   ├── base.py                  # BaseSourceConnector abstraction
│   │   ├── local_client.py          # Zero-credential local folder adapter
│   │   ├── sharepoint_client.py     # Microsoft Graph API + MSAL client
│   │   └── excel_parser.py          # Defensive messy Excel parser
│   ├── validation/
│   │   └── validator.py             # Schema contract validator & quarantine router
│   ├── warehouse/
│   │   └── duckdb_client.py         # DuckDB schema init & atomic per-file loader
│   ├── qa/
│   │   └── reconciler.py            # Reconciliation checks, DQ scores & report writer
│   └── alerts/
│       └── notifier.py              # JSONL alert log + optional Slack/Teams webhook
├── dbt_project/
│   ├── models/staging/              # stg_customers, stg_products, stg_sales
│   ├── models/marts/                # Kimball dims, facts, quarantine & daily summary
│   ├── macros/                      # Custom schema naming macro
│   └── tests/                       # Singular reconciliation & business-rule tests
├── dags/
│   └── sharepoint_to_warehouse_dag.py
├── dashboard/
│   └── app.py                       # Streamlit monitoring & DQ dashboard
├── scripts/
│   └── generate_sample_data.py      # Synthetic messy Excel + 19 injected errors
├── tests/
│   └── test_pipeline.py             # pytest unit & integration suite
├── docs/
│   ├── ARCHITECTURE.md              # Detailed design, Snowflake path & scaling guide
│   └── INTERVIEW_GUIDE.md           # 2-min Thorogood script & JPMC controls framing
├── .github/workflows/ci.yml
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
└── .env.example
```

---

## Quickstart

### 1. Local Mode (Zero Cloud Credentials Required)

```bash
# Clone & create virtual environment
git clone https://github.com/Akshatha-Balu/sharepoint-to-warehouse-pipeline.git
cd sharepoint-to-warehouse-pipeline
python -m venv .venv

# Activate venv (Windows PowerShell)
.venv\Scripts\Activate.ps1
# (macOS/Linux: source .venv/bin/activate)

# Install dependencies
pip install -r requirements.txt

# 1. Generate 7 messy Excel files (4 valid-structure + 3 contract-breaking, 19 injected errors)
python scripts/generate_sample_data.py

# 2. Run end-to-end pipeline (Ingest -> Validate/Quarantine -> Load -> dbt -> QA)
python -m src.pipeline

# 3. Re-run to verify SHA-256 idempotency (unchanged files skipped, 0 duplicates)
python -m src.pipeline

# 4. Run unit/integration tests
pytest

# 5. Launch the Streamlit monitoring dashboard
streamlit run dashboard/app.py
```

Outputs generated locally:
- Warehouse: `warehouse/analytics.duckdb`
- Quarantined files & rejection JSONs: `data/quarantine/<run_id>/`
- Structured alerts: `data/alerts/alerts.jsonl`
- Reconciliation report: `reports/latest_reconciliation.md` & `.json`

### 2. Apache Airflow in Docker

```bash
cp .env.example .env
python scripts/generate_sample_data.py
docker compose up --build
```
- **Airflow UI:** `http://localhost:8080` (default credentials: `admin` / `admin`)
- **Streamlit Dashboard:** `http://localhost:8501`

### 3. SharePoint / Microsoft Graph API Mode

1. Register an app in Microsoft Entra ID (Azure AD) with `Sites.Selected` or `Sites.Read.All` application permission and grant admin consent.
2. Copy `.env.example` to `.env` and fill in `SOURCE_MODE=sharepoint`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `SHAREPOINT_SITE_ID`, `SHAREPOINT_DRIVE_ID`, and `SHAREPOINT_FOLDER_PATH`.
3. Run `python -m src.pipeline` — the exact same validation, quarantine, dbt, and QA layers execute against live SharePoint spreadsheets.

---

## Interview Preparation

Ready-to-use storytelling materials are included in [docs/INTERVIEW_GUIDE.md](docs/INTERVIEW_GUIDE.md):
- 30-second non-technical client explanation
- 2-minute Thorogood walkthrough script (Problem → Evidence → Solution → Results → Learning)
- JPMC / controls-focused framing
- Crisp answers for common architecture & scaling follow-up questions
