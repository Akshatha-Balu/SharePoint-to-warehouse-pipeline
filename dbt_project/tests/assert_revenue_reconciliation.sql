-- Singular test: Staging net revenue must equal fct_sales + fct_sales_quarantine within $0.01
WITH totals AS (
    SELECT
        (SELECT COALESCE(SUM(net_amount), 0) FROM {{ ref('stg_sales') }}) AS stg_rev,
        (SELECT COALESCE(SUM(net_amount), 0) FROM {{ ref('fct_sales') }}) AS fct_rev,
        (SELECT COALESCE(SUM(net_amount), 0) FROM {{ ref('fct_sales_quarantine') }}) AS quar_rev
)
SELECT *
FROM totals
WHERE ABS((fct_rev + quar_rev) - stg_rev) > 0.01
