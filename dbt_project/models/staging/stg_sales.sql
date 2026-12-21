WITH source AS (
    SELECT * FROM {{ source('raw', 'sales_transactions') }}
),

valid_customers AS (
    SELECT DISTINCT customer_id
    FROM {{ ref('stg_customers') }}
    WHERE is_valid_row AND NOT is_duplicate_pk
),

valid_products AS (
    SELECT DISTINCT product_id
    FROM {{ ref('stg_products') }}
    WHERE is_valid_row AND NOT is_duplicate_pk
),

cleaned AS (
    SELECT
        NULLIF(UPPER(TRIM(transaction_id)), '') AS transaction_id,
        COALESCE(
            TRY_CAST(TRY_STRPTIME(TRIM(transaction_date), '%Y-%m-%d') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(transaction_date), '%d-%m-%Y') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(transaction_date), '%d/%m/%Y') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(transaction_date), '%Y-%m-%d %H:%M:%S') AS DATE),
            TRY_CAST(TRIM(transaction_date) AS DATE)
        ) AS transaction_date,
        NULLIF(UPPER(TRIM(customer_id)), '') AS customer_id,
        NULLIF(UPPER(TRIM(product_id)), '') AS product_id,
        CASE
            WHEN LOWER(TRIM(store_region)) = 'north' THEN 'North'
            WHEN LOWER(TRIM(store_region)) = 'south' THEN 'South'
            WHEN LOWER(TRIM(store_region)) = 'east' THEN 'East'
            WHEN LOWER(TRIM(store_region)) = 'west' THEN 'West'
            ELSE NULLIF(TRIM(store_region), '')
        END AS store_region,
        TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(quantity), '[^0-9.-]', '', 'g'), '') AS INTEGER) AS quantity,
        TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(unit_price), '[^0-9.-]', '', 'g'), '') AS DOUBLE) AS unit_price,
        COALESCE(
            TRY_CAST(NULLIF(REGEXP_REPLACE(TRIM(discount_pct), '[^0-9.-]', '', 'g'), '') AS DOUBLE),
            0.0
        ) AS discount_pct,
        CASE
            WHEN LOWER(TRIM(channel)) = 'online' THEN 'Online'
            WHEN LOWER(TRIM(channel)) = 'retail' THEN 'Retail'
            WHEN LOWER(TRIM(channel)) = 'wholesale' THEN 'Wholesale'
            ELSE NULLIF(TRIM(channel), '')
        END AS channel,
        CASE
            WHEN LOWER(TRIM(payment_status)) = 'paid' THEN 'Paid'
            WHEN LOWER(TRIM(payment_status)) = 'pending' THEN 'Pending'
            WHEN LOWER(TRIM(payment_status)) = 'refunded' THEN 'Refunded'
            ELSE NULLIF(TRIM(payment_status), '')
        END AS payment_status,
        _source_file,
        _file_hash,
        _run_id,
        _row_num,
        _ingested_at
    FROM source
),

enriched AS (
    SELECT
        c.*,
        ROUND(COALESCE(c.quantity, 0) * COALESCE(c.unit_price, 0.0), 2) AS gross_amount,
        ROUND(
            COALESCE(c.quantity, 0) * COALESCE(c.unit_price, 0.0) * (1.0 - COALESCE(c.discount_pct, 0.0)),
            2
        ) AS net_amount,
        (vc.customer_id IS NOT NULL) AS customer_exists,
        (vp.product_id IS NOT NULL) AS product_exists,
        CASE
            WHEN c.transaction_id IS NOT NULL
                 AND ROW_NUMBER() OVER (
                     PARTITION BY c.transaction_id
                     ORDER BY c._ingested_at ASC, c._row_num ASC
                 ) > 1
            THEN TRUE
            ELSE FALSE
        END AS is_duplicate_pk
    FROM cleaned c
    LEFT JOIN valid_customers vc ON c.customer_id = vc.customer_id
    LEFT JOIN valid_products vp ON c.product_id = vp.product_id
),

flagged AS (
    SELECT
        *,
        TRIM(BOTH '|' FROM CONCAT_WS(
            '|',
            CASE WHEN transaction_id IS NULL THEN 'MISSING_TRANSACTION_ID' END,
            CASE WHEN transaction_date IS NULL THEN 'INVALID_DATE' END,
            CASE WHEN transaction_date > CURRENT_DATE THEN 'FUTURE_DATE' END,
            CASE WHEN customer_id IS NULL THEN 'MISSING_CUSTOMER_ID' END,
            CASE WHEN customer_id IS NOT NULL AND NOT customer_exists THEN 'ORPHAN_CUSTOMER_ID' END,
            CASE WHEN product_id IS NULL THEN 'MISSING_PRODUCT_ID' END,
            CASE WHEN product_id IS NOT NULL AND NOT product_exists THEN 'ORPHAN_PRODUCT_ID' END,
            CASE WHEN store_region IS NULL OR store_region NOT IN ('North', 'South', 'East', 'West') THEN 'INVALID_REGION' END,
            CASE WHEN quantity IS NULL OR quantity <= 0 OR quantity > 10000 THEN 'INVALID_QUANTITY' END,
            CASE WHEN unit_price IS NULL OR unit_price <= 0 OR unit_price > 50000 THEN 'INVALID_UNIT_PRICE' END,
            CASE WHEN discount_pct < 0 OR discount_pct > 0.60 THEN 'INVALID_DISCOUNT' END,
            CASE WHEN channel IS NULL OR channel NOT IN ('Online', 'Retail', 'Wholesale') THEN 'INVALID_CHANNEL' END,
            CASE WHEN payment_status IS NULL OR payment_status NOT IN ('Paid', 'Pending', 'Refunded') THEN 'INVALID_PAYMENT_STATUS' END,
            CASE WHEN is_duplicate_pk THEN 'DUPLICATE_PK' END
        )) AS dq_failure_reasons
    FROM enriched
)

SELECT
    transaction_id,
    transaction_date,
    customer_id,
    product_id,
    store_region,
    quantity,
    unit_price,
    discount_pct,
    gross_amount,
    net_amount,
    channel,
    payment_status,
    customer_exists,
    product_exists,
    is_duplicate_pk,
    dq_failure_reasons,
    (dq_failure_reasons = '') AS is_valid_row,
    _source_file,
    _file_hash,
    _run_id,
    _row_num,
    _ingested_at
FROM flagged
