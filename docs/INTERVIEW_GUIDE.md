# Interview Preparation Guide (Thorogood & Controls Framing)

> Replace any placeholder numbers with the exact verified numbers from `reports/latest_reconciliation.md` after running `python -m src.pipeline`.

## 30-Second Non-Technical Client Pitch

"Many businesses keep important sales and product figures inside Excel files stored on SharePoint. When those spreadsheets have moving headers, missing columns, or typos, bad data quietly ends up in executive dashboards. I built an automated gatekeeper pipeline: it checks every incoming spreadsheet against an agreed rulebook, puts broken files in a quarantine folder with a clear alert, cleans and verifies the good ones, and produces a proof sheet showing that every single row and dollar matches from source to dashboard."

## 2-Minute Thorogood Walkthrough (Problem → Decisions → Results)

1. **Problem (20 sec):**
   "Companies often keep critical business data in Excel files on SharePoint. Loading them reliably is hard because of Microsoft authentication and messy spreadsheets—merged banners, shifted headers, and columns that change silently. At the same time, teams increasingly generate dbt models with AI without automated checks proving those models match source data."
2. **Evidence (10 sec):**
   "I saw both pain points repeatedly across r/dataengineering discussions, so I combined them into one end-to-end engineering project."
3. **Solution (40 sec):**
   "My pipeline uses a swappable connector interface supporting both local folders and the Microsoft Graph API with SHA-256 change detection so only new or modified files load. A defensive Excel parser unmerges banners, auto-detects shifted headers, and strips footer 'Total' rows while counting every skipped row. YAML schema contracts quarantine broken files with structured JSON alerts. Valid files load atomically into DuckDB raw tables as VARCHAR to preserve fidelity. From there, dbt models staging and a Kimball star schema—dimensions, facts, and a dead-letter quarantine table—orchestrated by Airflow in Docker."
4. **Result (30 sec):**
   "My automated QA layer reconciles row counts and revenue down to the penny and benchmarks itself against deliberate injected errors—catching **19 of 19 injected errors across 7 test files** *(verify exact run output in `reports/latest_reconciliation.md`)*, with a full run completing in just a few seconds and reruns skipping 100% of unchanged files with zero duplicates."
5. **Learning (20 sec):**
   "The trickiest design trade-off was strict referential integrity between `fct_sales` and `dim_customers`. Initially, a customer with a malformed email was filtered out of the dimension table, which caused dbt's `relationships` test to flag valid sales rows referencing that customer. Fixing `stg_sales` to validate foreign keys against the clean dimension set kept the star schema strictly consistent while preserving every flagged row in the quarantine audit table."

## JPMC / Controls Framing (Alternative Angle)

Emphasize **auditability, segregation of duties, and detective/preventive controls**:
- **Preventive control:** YAML schema contracts block corrupt files before raw ingestion (`data/quarantine/` + immutable `.rejection.json`).
- **Detective control:** Automated dbt tests (`unique`, `not_null`, `relationships`, custom singular reconciliation tests) plus SHA-256 lineage hashing (`_file_hash`, `_run_id`, `_row_num`).
- **Zero silent loss:** Raw-to-mart row conservation (`raw = clean_mart + quarantine`) and penny-accurate revenue parity guarantee SOX-friendly completeness.

## Defensible Design Decisions (Anticipated Questions)

| Question | Crisp Answer |
| :--- | :--- |
| **Why schema contracts instead of loading everything as-is?** | Silent corruption is far costlier than a loud failure. Contracts fail fast at ingestion with actionable JSON diagnostics while allowing valid-structure files to flow through auditable row-level QA. |
| **Why dbt and Kimball star schema?** | dbt separates SQL business logic from ingestion, gives version-controlled models and automated tests, and compiles across DuckDB and Snowflake. Kimball facts/dimensions optimize BI slicing and mirror real consulting deliverables. |
| **Why SHA-256 hash instead of modified timestamp?** | Timestamps can change when someone re-saves or edits metadata without altering data. Content hashing guarantees idempotent reloads strictly on true content changes. |
| **How is the pipeline idempotent?** | Two safeguards: (1) SHA-256 skip check ignores unchanged files; (2) atomic transaction deletes rows matching `_source_file` before inserting the updated batch—zero duplicates on rerun or backfill. |
| **What happens if a column changes or a sheet is missing?** | Missing required columns or renamed sheets trigger `ERROR` contract breaches: the file is copied to `data/quarantine/<run_id>/` with a `.rejection.json` report, an alert fires, and zero rows enter the raw table. Extra columns emit a `WARNING` for schema drift visibility. |
| **How would you scale to 500 spreadsheets?** | YAML-driven onboarding, Airflow dynamic task mapping for parallel ingestion, Azure Key Vault for secrets, incremental dbt models, and swapping DuckDB for Snowflake/Databricks. |
| **What would you improve next?** | Streaming/chunked parsing for multi-hundred-MB Excel files, column-level lineage via OpenLineage/Purview, and automated SharePoint Graph delta-link persistence. |
