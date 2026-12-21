-- Singular test: Every raw sales row must appear in either fct_sales or fct_sales_quarantine
WITH counts AS (
    SELECT
        (SELECT COUNT(*) FROM {{ source('raw', 'sales_transactions') }}) AS raw_cnt,
        (SELECT COUNT(*) FROM {{ ref('fct_sales') }}) AS fct_cnt,
        (SELECT COUNT(*) FROM {{ ref('fct_sales_quarantine') }}) AS quar_cnt
)
SELECT *
FROM counts
WHERE (fct_cnt + quar_cnt) != raw_cnt
