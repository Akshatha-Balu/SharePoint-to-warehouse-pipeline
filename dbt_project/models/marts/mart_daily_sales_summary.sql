SELECT
    f.transaction_date,
    f.store_region,
    f.channel,
    p.category AS product_category,
    COUNT(DISTINCT f.transaction_id) AS transaction_count,
    SUM(f.quantity) AS total_units_sold,
    ROUND(SUM(f.gross_amount), 2) AS total_gross_revenue,
    ROUND(SUM(f.net_amount), 2) AS total_net_revenue,
    ROUND(SUM(f.gross_profit), 2) AS total_gross_profit
FROM {{ ref('fct_sales') }} f
INNER JOIN {{ ref('dim_products') }} p
    ON f.product_id = p.product_id
GROUP BY
    f.transaction_date,
    f.store_region,
    f.channel,
    p.category
ORDER BY
    f.transaction_date,
    f.store_region,
    f.channel,
    p.category
