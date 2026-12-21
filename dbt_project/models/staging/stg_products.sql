WITH source AS (
    SELECT * FROM {{ source('raw', 'products') }}
),

cleaned AS (
    SELECT
        NULLIF(UPPER(TRIM(product_id)), '') AS product_id,
        NULLIF(TRIM(product_name), '') AS product_name,
        CASE
            WHEN LOWER(TRIM(category)) = 'beverages' THEN 'Beverages'
            WHEN LOWER(TRIM(category)) = 'snacks' THEN 'Snacks'
            WHEN LOWER(TRIM(category)) = 'household' THEN 'Household'
            WHEN LOWER(TRIM(category)) = 'personal care' THEN 'Personal Care'
            WHEN LOWER(TRIM(category)) = 'dairy' THEN 'Dairy'
            ELSE NULLIF(TRIM(category), '')
        END AS category,
        NULLIF(TRIM(subcategory), '') AS subcategory,
        TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(unit_cost), '[^0-9.-]', '', 'g'), '') AS DOUBLE) AS unit_cost,
        TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(list_price), '[^0-9.-]', '', 'g'), '') AS DOUBLE) AS list_price,
        NULLIF(TRIM(supplier), '') AS supplier,
        CASE
            WHEN LOWER(TRIM(is_discontinued)) IN ('true', 'yes', 'y', '1') THEN TRUE
            WHEN LOWER(TRIM(is_discontinued)) IN ('false', 'no', 'n', '0') THEN FALSE
            ELSE FALSE
        END AS is_discontinued,
        _source_file,
        _file_hash,
        _run_id,
        _row_num,
        _ingested_at
    FROM source
),

deduped AS (
    SELECT
        *,
        CASE
            WHEN product_id IS NOT NULL
                 AND ROW_NUMBER() OVER (
                     PARTITION BY product_id
                     ORDER BY _ingested_at ASC, _row_num ASC
                 ) > 1
            THEN TRUE
            ELSE FALSE
        END AS is_duplicate_pk
    FROM cleaned
),

validated AS (
    SELECT
        *,
        TRIM(BOTH '|' FROM CONCAT_WS(
            '|',
            CASE WHEN product_id IS NULL THEN 'MISSING_PRODUCT_ID' END,
            CASE WHEN product_name IS NULL THEN 'MISSING_PRODUCT_NAME' END,
            CASE WHEN category IS NULL OR category NOT IN ('Beverages', 'Snacks', 'Household', 'Personal Care', 'Dairy') THEN 'INVALID_CATEGORY' END,
            CASE WHEN unit_cost IS NULL OR unit_cost <= 0 THEN 'INVALID_UNIT_COST' END,
            CASE WHEN list_price IS NULL OR list_price <= 0 THEN 'INVALID_LIST_PRICE' END,
            CASE WHEN is_duplicate_pk THEN 'DUPLICATE_PK' END
        )) AS dq_failure_reasons
    FROM deduped
)

SELECT
    product_id,
    product_name,
    category,
    subcategory,
    unit_cost,
    list_price,
    CASE
        WHEN list_price > 0 AND unit_cost IS NOT NULL THEN ROUND((list_price - unit_cost) / list_price, 4)
        ELSE NULL
    END AS gross_margin_pct,
    supplier,
    is_discontinued,
    is_duplicate_pk,
    dq_failure_reasons,
    (dq_failure_reasons = '') AS is_valid_row,
    _source_file,
    _file_hash,
    _run_id,
    _row_num,
    _ingested_at
FROM validated
