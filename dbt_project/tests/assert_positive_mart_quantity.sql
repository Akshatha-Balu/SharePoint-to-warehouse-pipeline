-- Singular test: Every row in fct_sales must have strictly positive quantity and unit price
SELECT transaction_id, quantity, unit_price
FROM {{ ref('fct_sales') }}
WHERE quantity <= 0 OR unit_price <= 0
