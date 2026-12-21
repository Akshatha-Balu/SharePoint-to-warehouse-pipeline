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
    is_duplicate_pk,
    dq_failure_reasons,
    _source_file,
    _run_id,
    _row_num,
    _ingested_at
FROM {{ ref('stg_sales') }}
WHERE NOT is_valid_row
   OR is_duplicate_pk
