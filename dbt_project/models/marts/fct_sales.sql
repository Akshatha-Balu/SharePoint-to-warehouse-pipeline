SELECT
    s.transaction_id,
    s.transaction_date,
    CAST(STRFTIME(s.transaction_date, '%Y%m%d') AS INTEGER) AS date_key,
    s.customer_id,
    s.product_id,
    s.store_region,
    s.quantity,
    s.unit_price,
    s.discount_pct,
    s.gross_amount,
    s.net_amount,
    ROUND(s.quantity * p.unit_cost, 2) AS total_cost,
    ROUND(s.net_amount - (s.quantity * p.unit_cost), 2) AS gross_profit,
    s.channel,
    s.payment_status,
    s._source_file,
    s._run_id,
    s._ingested_at
FROM {{ ref('stg_sales') }} s
INNER JOIN {{ ref('dim_products') }} p
    ON s.product_id = p.product_id
WHERE s.is_valid_row
  AND NOT s.is_duplicate_pk
