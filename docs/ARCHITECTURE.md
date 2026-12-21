# Architecture & Technical Design

## Overview

The **SharePoint-to-Warehouse Data Engineering Pipeline** ingests messy, human-edited Excel workbooks from SharePoint (or a local drop folder with zero cloud setup), enforces YAML-based schema contracts, routes invalid files to quarantine with structured rejection reports, loads validated raw data idempotently into DuckDB, models a Kimball star schema using dbt, runs automated QA reconciliation checks, and monitors everything via Apache Airflow and Streamlit.

```mermaid
flowchart LR
    subgraph Sources["Source Layer"]
        SP["SharePoint Document Library<br/>(Microsoft Graph API + MSAL)"]
        LOC["Local Incoming Folder<br/>(data/incoming/*.xlsx)"]
    end

    subgraph Ingest["Ingestion & Validation (Python)"]
        HASH["Change Detection<br/>(SHA-256 Hash + eTag)"]
        PARSE["Messy Excel Parser<br/>(Unmerge, Header Detect, Strip Totals)"]
        CONTRACT["YAML Schema Contracts<br/>(Types, Null Rates, Bounds, Aliases)"]
        QUAR["Quarantine Folder<br/>(data/quarantine/ + JSON Report + Alerts)"]
    end

    subgraph Warehouse["Warehouse (DuckDB / Snowflake-Ready)"]
        RAW["raw.*<br/>(VARCHAR Source Fidelity + Lineage)"]
        STG["staging.* (dbt)<br/>(Typed, Cleaned, Deduped, DQ Flags)"]
        MARTS["marts.* (dbt Kimball)<br/>dim_customers · dim_products · dim_date<br/>fct_sales · mart_daily_sales_summary"]
        DEAD["marts.fct_sales_quarantine<br/>(Row-Level Dead-Letter Audit)"]
        META["_meta & qa.*<br/>Ingestion Log · DQ Scores · Reconciliation"]
    end

    subgraph Ops["Orchestration & Observability"]
        AF["Apache Airflow (Docker)<br/>DAG · Retries · Failure Callbacks"]
        ST["Streamlit Dashboard<br/>Health · Quarantine · Reconciliation"]
    end

    SP --> HASH
    LOC --> HASH
    HASH -->|New / Modified| PARSE
    HASH -.->|Unchanged| SKIP["Skip (Idempotent)"]
    PARSE --> CONTRACT
    CONTRACT -->|Schema Breach| QUAR
    CONTRACT -->|Valid Structure| RAW
    RAW --> STG
    STG -->|Valid Rows| MARTS
    STG -->|Flagged / Dup Rows| DEAD
    MARTS --> META
    DEAD --> META
    RAW --> META
    AF -.->|Orchestrates| Ingest
    AF -.->|Orchestrates| STG
    META --> ST
    MARTS --> ST
```

## Layer Responsibilities

| Layer | Schema | Materialization | Responsibility |
| :--- | :--- | :--- | :--- |
| **Metadata** | `_meta` | Persistent table | Tracks every discovered file, SHA-256 hash, header row detected, merged cells unmerged, blank/footer rows skipped, status (`LOADED`, `SKIPPED_UNCHANGED`, `QUARANTINED`). |
| **Raw** | `raw` | Atomic delete-and-insert per `_source_file` | Stores every data column as `VARCHAR` plus lineage columns (`_source_file`, `_file_hash`, `_run_id`, `_row_num`, `_ingested_at`). Never silently coerces or drops values. |
| **Staging** | `staging` | dbt table | Parses mixed dates (`YYYY-MM-DD`, `DD/MM/YYYY`, `DD-MM-YYYY`), strips currency formatting (`$1,234.50`), normalizes casing/whitespace, flags duplicate PKs and business-rule failures (`dq_failure_reasons`). |
| **Marts** | `marts` | dbt table (Kimball) | Conformed dimensions (`dim_customers`, `dim_products`, `dim_date`), clean reconciled fact table (`fct_sales`), dead-letter audit table (`fct_sales_quarantine`), and pre-aggregated BI summary (`mart_daily_sales_summary`). |
| **QA & Audit** | `qa` | Persistent tables | Run history, per-file contract results, layer-to-layer reconciliation checks, 0-100 DQ scorecards, and injected-error detection benchmarks. |

## Key Engineering Decisions

1. **Connector Adapter Pattern (`BaseSourceConnector`)**: Local folder and Microsoft Graph API share the exact same interface (`list_files`, `fetch_file`). You can develop locally with zero credentials and flip `SOURCE_MODE=sharepoint` in production.
2. **SHA-256 Content Hash Change Detection**: SharePoint `lastModifiedDateTime` can change when metadata or comments are touched without changing cell data. Hashing file bytes guarantees only genuine content changes trigger a reload.
3. **File-Level vs. Row-Level Quarantine**:
   - **File-level** breaches (missing sheet, missing required column, corrupt workbook, excessive null rate) reject the entire file before raw load so broken schemas never pollute the warehouse.
   - **Row-level** anomalies (single bad email, negative quantity, duplicate PK, orphan FK) are loaded into `raw.*` for auditability, flagged in `staging.*`, and routed to `marts.fct_sales_quarantine` so clean facts stay 100% trustworthy while **every single row and dollar reconciles**.
4. **DuckDB Now, Snowflake Tomorrow**: dbt abstracts the SQL warehouse dialect. Moving to a client Snowflake environment requires only swapping the adapter in `dbt_project/profiles.yml` and replacing `DuckDBWarehouse` with a Snowflake/COPY loader — zero changes to business SQL models or YAML contracts.

## Scaling to 500+ Spreadsheets at a Client

- **Config-driven onboarding**: Adding spreadsheet #501 means dropping one YAML contract file into `config/contracts/` — no pipeline code changes.
- **Parallel ingestion**: Replace the serial loop in `ingest_validate_load` with Airflow dynamic task mapping (`.expand()`) across files or dataset groups.
- **Secrets management**: Store Azure AD client credentials, webhook URLs, and warehouse keys in Azure Key Vault / AWS Secrets Manager / Airflow Connections rather than `.env`.
- **Incremental dbt & partitioning**: Switch large fact tables from `table` to `incremental` with merge keys and cluster/partition on `transaction_date`.
- **Governance & lineage**: Expose dbt docs (`dbt docs generate`) and integrate OpenLineage / Microsoft Purview for column-level lineage across finance reports.
- **Alert fatigue control**: Route `ERROR` quarantine alerts immediately to Slack/Teams; batch `INFO` run summaries into a daily digest.
