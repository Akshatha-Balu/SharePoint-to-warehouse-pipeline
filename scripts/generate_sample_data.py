"""Generate realistic messy SharePoint-style Excel spreadsheets with deliberate injected errors.

Creates:
- Clean-structure (but messy!) valid spreadsheets that exercise auto-header detection,
  merged title banners, column aliases, whitespace/casing cleanup, currency strings,
  mixed date formats, and footer summary rows.
- Row-level injected errors inside valid files (duplicate PKs, null critical keys,
  negative quantities, orphan foreign keys, invalid emails, out-of-range discounts,
  invalid enum values, future dates).
- File-level contract-breaking spreadsheets that trigger quarantine (missing required
  column, wrong sheet name, corrupted/excessive null rate).
- A ground-truth manifest (`data/injected_errors_manifest.json`) so the QA layer
  can quantitatively prove how many injected errors were caught.
"""

from __future__ import annotations

import json
import random
from datetime import date, timedelta
from pathlib import Path

import openpyxl
from openpyxl.styles import Alignment, Font, PatternFill

ROOT_DIR = Path(__file__).resolve().parent.parent
INCOMING_DIR = ROOT_DIR / "data" / "incoming"
MANIFEST_PATH = ROOT_DIR / "data" / "injected_errors_manifest.json"

RNG = random.Random(42)

FIRST_NAMES = [
    "Aarav", "Priya", "Liam", "Maya", "Noah", "Ananya", "Ethan", "Sofia",
    "Rohan", "Emma", "Lucas", "Diya", "Oliver", "Chloe", "Kabir", "Zoe",
]
LAST_NAMES = [
    "Patel", "Smith", "Sharma", "Johnson", "Nair", "Brown", "Mehta", "Davis",
    "Verma", "Wilson", "Iyer", "Taylor", "Gupta", "Moore", "Rao", "Clark",
]
SEGMENTS = ["Enterprise", "SMB", "Consumer", "Wholesale"]
REGIONS = ["North", "South", "East", "West"]
COUNTRIES = ["UK", "India", "USA", "Germany", "Singapore"]
CATEGORIES = {
    "Beverages": ["Sparkling Water", "Cold Brew", "Green Tea", "Electrolyte Drink"],
    "Snacks": ["Protein Bar", "Roasted Almonds", "Baked Crisps", "Trail Mix"],
    "Household": ["Laundry Pods", "Dish Soap", "Surface Spray", "Paper Towels"],
    "Personal Care": ["Face Wash", "Shampoo", "Hand Cream", "Lip Balm"],
    "Dairy": ["Greek Yogurt", "Oat Milk", "Aged Cheddar", "Butter"],
}
SUPPLIERS = ["NorthStar Foods", "GlobalPack Ltd", "PureSource Co", "Apex Consumer"]
CHANNELS = ["Online", "Retail", "Wholesale"]
PAYMENT_STATUSES = ["Paid", "Pending", "Refunded"]


def _style_banner(ws, title: str, subtitle: str, num_cols: int) -> None:
    ws.merge_cells(start_row=1, start_column=1, end_row=1, end_column=num_cols)
    cell = ws.cell(row=1, column=1, value=title)
    cell.font = Font(size=14, bold=True, color="FFFFFF")
    cell.fill = PatternFill("solid", fgColor="1F4E78")
    cell.alignment = Alignment(horizontal="left", vertical="center")

    ws.merge_cells(start_row=2, start_column=1, end_row=2, end_column=num_cols)
    sub = ws.cell(row=2, column=1, value=subtitle)
    sub.font = Font(size=9, italic=True, color="333333")
    sub.fill = PatternFill("solid", fgColor="D9E1F2")
    # Leave row 3 blank intentionally (shifted header test!)


def _write_header(ws, row_idx: int, headers: list[str]) -> None:
    for col_idx, name in enumerate(headers, start=1):
        cell = ws.cell(row=row_idx, column=col_idx, value=name)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="2F5597")


def build_customers_file(errors: list[dict]) -> list[str]:
    path = INCOMING_DIR / "customers_master_2025.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Customers"

    headers = [" Cust ID ", "Full Name", "Contact Email", "Segment", "Region", "Country", "Join Date", "Active"]
    _style_banner(ws, "Thorogood Client Demo — Regional Customer Master", "Exported from SharePoint Finance Library (CONFIDENTIAL)", len(headers))
    _write_header(ws, 4, headers)

    customer_ids: list[str] = []
    rows: list[list] = []
    base_date = date(2023, 1, 15)

    for i in range(1, 51):
        cid = f"CUST-{1000 + i}"
        customer_ids.append(cid)
        fn, ln = RNG.choice(FIRST_NAMES), RNG.choice(LAST_NAMES)
        name = f"  {fn} {ln}  " if i % 6 == 0 else f"{fn} {ln}"
        email = f"{fn.lower()}.{ln.lower()}{i}@example.com"
        if i % 7 == 0:
            email = email.upper()  # messy casing
        seg = RNG.choice(SEGMENTS)
        reg = RNG.choice(REGIONS)
        if i % 8 == 0:
            reg = f" {reg.lower()} "  # whitespace + casing drift
        country = RNG.choice(COUNTRIES)
        signup = base_date + timedelta(days=RNG.randint(0, 700))
        signup_str = signup.strftime("%d/%m/%Y") if i % 5 == 0 else signup.strftime("%Y-%m-%d")
        active = RNG.choice(["Yes", "True", "1", "No", "False"]) if i % 4 == 0 else "Yes"
        rows.append([cid, name, email, seg, reg, country, signup_str, active])

    # Inject error 1: duplicate customer PK
    rows.append(["CUST-1005", "Duplicate Account", "dup.account@example.com", "Enterprise", "North", "UK", "2024-06-01", "Yes"])
    errors.append({
        "error_id": "ERR-001",
        "error_type": "duplicate_primary_key",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Duplicate customer_id CUST-1005 injected into customers master.",
    })

    # Inject error 2: invalid email format
    rows[9][2] = "not-an-email-address"
    errors.append({
        "error_id": "ERR-002",
        "error_type": "invalid_email_pattern",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Malformed email 'not-an-email-address' for CUST-1010.",
    })

    # Inject error 3: unexpected segment value
    rows[14][3] = "VIP_LEGACY"
    errors.append({
        "error_id": "ERR-003",
        "error_type": "invalid_enum_value",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Unrecognized segment 'VIP_LEGACY' for CUST-1015.",
    })

    # Inject error 4: null customer name
    rows[20][1] = None
    errors.append({
        "error_id": "ERR-004",
        "error_type": "null_non_nullable",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Missing customer_name (non-nullable) for CUST-1021.",
    })

    # Write rows + a blank spacer row + footer summary row
    cur = 5
    for idx, r in enumerate(rows):
        if idx == 25:
            cur += 1  # blank spacer row inside sheet
        for col_idx, val in enumerate(r, start=1):
            ws.cell(row=cur, column=col_idx, value=val)
        cur += 1

    ws.cell(row=cur + 1, column=1, value="Total Customers")
    ws.cell(row=cur + 1, column=2, value=len(rows))
    wb.save(path)
    return customer_ids


def build_products_file(errors: list[dict]) -> list[str]:
    path = INCOMING_DIR / "products_catalog_2025.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Products"

    headers = ["SKU", "Item Name", "Product Category", "Sub Category", "Cost", "MSRP", "Vendor", "Discontinued"]
    _style_banner(ws, "Consumer Goods Product Catalog — FY2025", "Maintained manually by Commercial Ops team", len(headers))
    _write_header(ws, 4, headers)

    product_ids: list[str] = []
    rows: list[list] = []
    idx = 1
    for cat, subs in CATEGORIES.items():
        for sub in subs:
            for variant in ("Classic", "Zero"):
                pid = f"PROD-{100 + idx}"
                product_ids.append(pid)
                cost = round(RNG.uniform(1.5, 18.0), 2)
                price = round(cost * RNG.uniform(1.4, 2.6), 2)
                cost_cell = f"${cost:,.2f}" if idx % 3 == 0 else cost
                price_cell = f"${price:,.2f}" if idx % 2 == 0 else price
                cat_cell = f" {cat.lower()} " if idx % 5 == 0 else cat
                disc = "No" if idx % 9 != 0 else "Yes"
                rows.append([pid, f"{sub} {variant}", cat_cell, sub, cost_cell, price_cell, RNG.choice(SUPPLIERS), disc])
                idx += 1

    # Inject error 5: duplicate product SKU
    rows.append(["PROD-103", "Duplicate Product Row", "Beverages", "Cold Brew", 4.50, 9.99, "NorthStar Foods", "No"])
    errors.append({
        "error_id": "ERR-005",
        "error_type": "duplicate_primary_key",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Duplicate product_id PROD-103 injected into products catalog.",
    })

    # Inject error 6: negative unit cost
    rows[7][4] = -5.25
    errors.append({
        "error_id": "ERR-006",
        "error_type": "negative_numeric_bound",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Negative unit_cost (-5.25) for PROD-108.",
    })

    # Inject error 7: invalid category
    rows[11][2] = "Electronics"
    errors.append({
        "error_id": "ERR-007",
        "error_type": "invalid_enum_value",
        "target_file": path.name,
        "expected_layer": "file_check_and_dbt_staging",
        "description": "Unrecognized category 'Electronics' for PROD-112.",
    })

    cur = 5
    for r in rows:
        for col_idx, val in enumerate(r, start=1):
            ws.cell(row=cur, column=col_idx, value=val)
        cur += 1

    ws.cell(row=cur, column=1, value="Grand Total")
    ws.cell(row=cur, column=2, value=f"{len(rows)} SKUs")
    wb.save(path)
    return product_ids


def _build_sales_month(
    filename: str,
    title: str,
    year: int,
    month: int,
    num_rows: int,
    customer_ids: list[str],
    product_ids: list[str],
    start_seq: int,
    errors: list[dict],
    inject_pack: str,
) -> None:
    path = INCOMING_DIR / filename
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sales"

    headers = [
        "TXN ID", "Sale Date", "Cust ID", "SKU", "Territory",
        "QTY", "Selling Price", "Discount %", "Sales Channel", "Status",
    ]
    _style_banner(ws, title, "Raw regional export — do not edit headers", len(headers))
    _write_header(ws, 4, headers)

    start_day = date(year, month, 1)
    rows: list[list] = []

    for i in range(num_rows):
        txn_id = f"TXN-{year}{month:02d}-{start_seq + i:04d}"
        txn_date = start_day + timedelta(days=RNG.randint(0, 27))
        date_val = txn_date.strftime("%d-%m-%Y") if i % 6 == 0 else txn_date.strftime("%Y-%m-%d")
        cid = RNG.choice(customer_ids)
        pid = RNG.choice(product_ids)
        region = RNG.choice(REGIONS)
        if i % 9 == 0:
            region = f" {region.upper()} "
        qty = RNG.randint(1, 25)
        price = round(RNG.uniform(4.5, 48.0), 2)
        price_val = f"${price:,.2f}" if i % 4 == 0 else price
        disc = round(RNG.choice([0.0, 0.05, 0.10, 0.15, 0.20]), 2)
        channel = RNG.choice(CHANNELS)
        status = RNG.choices(PAYMENT_STATUSES, weights=[0.80, 0.12, 0.08])[0]
        rows.append([txn_id, date_val, cid, pid, region, qty, price_val, disc, channel, status])

    if inject_pack == "jan":
        # Error 8: Duplicate transaction ID
        dup_row = list(rows[5])
        rows.append(dup_row)
        errors.append({
            "error_id": "ERR-008",
            "error_type": "duplicate_primary_key",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Duplicate transaction_id {dup_row[0]} injected into {filename}.",
        })
        # Error 9: Negative quantity
        rows[12][5] = -3
        errors.append({
            "error_id": "ERR-009",
            "error_type": "negative_quantity",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Negative quantity (-3) for {rows[12][0]} in {filename}.",
        })
        # Error 10: Orphan customer foreign key
        rows[20][2] = "CUST-9999"
        errors.append({
            "error_id": "ERR-010",
            "error_type": "orphan_foreign_key_customer",
            "target_file": filename,
            "expected_layer": "dbt_staging_and_reconciliation",
            "description": f"Unknown customer_id CUST-9999 on {rows[20][0]} in {filename}.",
        })
        # Error 11: Null transaction_id (non-nullable PK)
        rows[30][0] = None
        errors.append({
            "error_id": "ERR-011",
            "error_type": "null_primary_key",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Null transaction_id injected at row 31 in {filename}.",
        })
    elif inject_pack == "feb":
        # Error 12: Orphan product foreign key
        rows[8][3] = "PROD-999"
        errors.append({
            "error_id": "ERR-012",
            "error_type": "orphan_foreign_key_product",
            "target_file": filename,
            "expected_layer": "dbt_staging_and_reconciliation",
            "description": f"Unknown product_id PROD-999 on {rows[8][0]} in {filename}.",
        })
        # Error 13: Excessive discount (> 60% limit)
        rows[16][7] = 0.95
        errors.append({
            "error_id": "ERR-013",
            "error_type": "out_of_range_discount",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Discount 95% exceeds max 60% contract bound on {rows[16][0]}.",
        })
        # Error 14: Unparseable unit price
        rows[24][6] = "TBD"
        errors.append({
            "error_id": "ERR-014",
            "error_type": "invalid_data_type",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Non-numeric unit_price 'TBD' on {rows[24][0]}.",
        })
        # Error 15: Future transaction date
        future = (date.today() + timedelta(days=45)).strftime("%Y-%m-%d")
        rows[35][1] = future
        errors.append({
            "error_id": "ERR-015",
            "error_type": "future_transaction_date",
            "target_file": filename,
            "expected_layer": "dbt_staging_and_tests",
            "description": f"Future transaction_date {future} on {rows[35][0]}.",
        })
        # Error 16: Duplicate transaction ID in Feb
        dup2 = list(rows[40])
        rows.append(dup2)
        errors.append({
            "error_id": "ERR-016",
            "error_type": "duplicate_primary_key",
            "target_file": filename,
            "expected_layer": "file_check_and_dbt_staging",
            "description": f"Duplicate transaction_id {dup2[0]} injected into {filename}.",
        })

    cur = 5
    for idx, r in enumerate(rows):
        if idx == 50:
            cur += 1  # blank spacer row
        for col_idx, val in enumerate(r, start=1):
            ws.cell(row=cur, column=col_idx, value=val)
        cur += 1

    # Trailing footer summary row that must be excluded cleanly
    ws.cell(row=cur, column=1, value="TOTAL")
    ws.cell(row=cur, column=6, value=sum(int(r[5]) for r in rows if isinstance(r[5], int)))
    wb.save(path)


def build_bad_files(errors: list[dict]) -> None:
    # Bad File 1: Missing required column `unit_price`
    p1 = INCOMING_DIR / "sales_2025_03_missing_col.xlsx"
    wb1 = openpyxl.Workbook()
    ws1 = wb1.active
    ws1.title = "Sales"
    headers1 = ["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "channel", "payment_status"]
    _write_header(ws1, 1, headers1)
    ws1.append(["TXN-202503-0001", "2025-03-02", "CUST-1001", "PROD-101", "North", 5, "Online", "Paid"])
    ws1.append(["TXN-202503-0002", "2025-03-03", "CUST-1002", "PROD-102", "East", 2, "Retail", "Paid"])
    wb1.save(p1)
    errors.append({
        "error_id": "ERR-017",
        "error_type": "missing_required_column",
        "target_file": p1.name,
        "expected_layer": "file_quarantine",
        "description": "Missing required column 'unit_price' triggers full-file quarantine.",
    })

    # Bad File 2: Wrong sheet name
    p2 = INCOMING_DIR / "sales_2025_04_wrong_sheet.xlsx"
    wb2 = openpyxl.Workbook()
    ws2 = wb2.active
    ws2.title = "Sheet1_Old"
    ws2.append(["transaction_id", "transaction_date", "customer_id", "product_id", "store_region", "quantity", "unit_price", "channel", "payment_status"])
    ws2.append(["TXN-202504-0001", "2025-04-01", "CUST-1003", "PROD-104", "West", 4, 15.0, "Online", "Paid"])
    wb2.save(p2)
    errors.append({
        "error_id": "ERR-018",
        "error_type": "missing_expected_sheet",
        "target_file": p2.name,
        "expected_layer": "file_quarantine",
        "description": "Expected sheet 'Sales' renamed to 'Sheet1_Old'; triggers full-file quarantine.",
    })

    # Bad File 3: Excessive null rate in customers file (> 20% overall / > 5% PK)
    p3 = INCOMING_DIR / "customers_2025_corrupt_nulls.xlsx"
    wb3 = openpyxl.Workbook()
    ws3 = wb3.active
    ws3.title = "Customers"
    ws3.append(["customer_id", "customer_name", "email", "segment", "region", "country", "signup_date", "is_active"])
    for i in range(10):
        ws3.append([None if i < 6 else f"CUST-200{i}", None if i < 5 else "Name", None, "SMB", "North", "UK", "2025-01-01", "Yes"])
    wb3.save(p3)
    errors.append({
        "error_id": "ERR-019",
        "error_type": "excessive_null_rate",
        "target_file": p3.name,
        "expected_layer": "file_quarantine",
        "description": "60% null customer_id and 100% null email breaches schema contract threshold.",
    })


def generate_all() -> dict:
    INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    # Clean previous generated xlsx files
    for old in INCOMING_DIR.glob("*.xlsx"):
        old.unlink()

    errors: list[dict] = []
    customer_ids = build_customers_file(errors)
    product_ids = build_products_file(errors)
    _build_sales_month(
        "sales_2025_01_january.xlsx",
        "Regional Sales Export — January 2025",
        2025, 1, 140, customer_ids, product_ids, 1, errors, "jan",
    )
    _build_sales_month(
        "sales_2025_02_february.xlsx",
        "Regional Sales Export — February 2025",
        2025, 2, 160, customer_ids, product_ids, 1, errors, "feb",
    )
    build_bad_files(errors)

    manifest = {
        "generated_on": date.today().isoformat(),
        "total_files": 7,
        "valid_structure_files": 4,
        "contract_breaking_files": 3,
        "total_injected_errors": len(errors),
        "errors": errors,
    }
    MANIFEST_PATH.parent.mkdir(parents=True, exist_ok=True)
    with MANIFEST_PATH.open("w", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)

    print(
        f"Generated {manifest['total_files']} Excel files in {INCOMING_DIR} "
        f"({manifest['valid_structure_files']} valid-structure messy, "
        f"{manifest['contract_breaking_files']} contract-breaking) "
        f"with {manifest['total_injected_errors']} deliberate injected errors."
    )
    return manifest


if __name__ == "__main__":
    generate_all()
