# SharePoint-to-Warehouse Data Engineering Pipeline
> End-to-end, contract-driven data engineering pipeline that ingests messy SharePoint Excel workbooks, validates schemas with automated quarantine & alerts, models a Kimball star schema in **dbt**, orchestrates runs via **Apache Airflow**, reconciles source-to-mart totals automatically, and monitors health through a **Streamlit** dashboard.
---
## Why
1. **Messy SharePoint Spreadsheets:** Critical business data lives in manually edited `.xlsx` files with merged title banners, shifted header rows, renamed columns, currency strings, mixed date formats, and trailing `"TOTAL"` rows — behind Microsoft Graph API authentication.
2. **Unverifiable Warehouse Models:** Teams increasingly generate SQL/dbt models quickly (including with AI) without automated reconciliation proving that rows or revenue weren't silently dropped, duplicated, or corrupted.
---
> *"Built an end-to-end SharePoint-to-warehouse data pipeline (Python, Microsoft Graph API, DuckDB, dbt, Airflow, Streamlit) that ingests messy Excel files with YAML schema contracts, automated quarantine, Kimball modeling, and source-to-mart reconciliation—catching **19 of 19 injected errors across 7 files** with **44 passing dbt tests** and zero unexplained row or revenue variance."*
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
