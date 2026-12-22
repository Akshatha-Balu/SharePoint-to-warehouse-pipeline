# Sales Data Health Center — Client Overview

## What This Solution Does (No Jargon)

Businesses often keep critical customer, product, and sales records inside Excel spreadsheets on SharePoint. When a file has a missing column, a renamed tab, too many blanks, or duplicate entries, those errors can quietly end up inside leadership reports.

This solution acts as an **automated quality gatekeeper**:

1. **Checks every spreadsheet automatically** before it reaches reporting.
2. **Sets aside broken files** with a plain-English reason and a downloadable correction report instead of loading bad numbers.
3. **Cleans and organizes valid data** into trusted sales, product, and customer views.
4. **Verifies every row and every dollar** so leadership can trust that nothing was lost or double-counted.
5. **Shows health at a glance** in the **Sales Data Health Center** dashboard.

---

## Dashboard Views: Business vs Technical

| Audience | View Mode | What They See |
| :--- | :--- | :--- |
| **Managers & Clients** | **Business View** *(default)* | Traffic-light health banner, plain-language KPIs, *"Files needing review"* with next actions, revenue held back, filtered sales charts, and Leadership Summary export. Technical jargon is hidden inside expandable sections. |
| **Data Engineers** | **Technical View** | Full validation codes, ingestion metadata (`item_id`, `eTag`, header row detected), complete reconciliation breakdown, step execution timings/retries, alert stream, and synthetic QA benchmarks. |

---

## How to Add a New Spreadsheet Source (1-Page Guide)

Onboarding a new SharePoint spreadsheet requires **no pipeline code changes**:

1. Copy an existing file under `config/contracts/` (for example, `customers.yml`) to `config/contracts/<your_dataset>.yml`.
2. Update:
   - `dataset`: short unique name (e.g., `regional_targets`)
   - `file_pattern`: filename glob (e.g., `*target*.xlsx`)
   - `expected_sheet`: worksheet tab name
   - `primary_key`: unique identifier column(s)
   - `columns`: expected column names, aliases, types, required flags, null-rate thresholds, and accepted values.
3. Drop a sample file into `data/incoming/` (or the configured SharePoint folder).
4. Run `python -m src.pipeline` — the new contract is discovered and enforced automatically.
