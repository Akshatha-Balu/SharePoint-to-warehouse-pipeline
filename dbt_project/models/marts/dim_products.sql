SELECT
    product_id,
    product_name,
    category,
    subcategory,
    unit_cost,
    list_price,
    gross_margin_pct,
    supplier,
    is_discontinued,
    _source_file,
    _ingested_at
FROM {{ ref('stg_products') }}
WHERE is_valid_row
  AND NOT is_duplicate_pk
