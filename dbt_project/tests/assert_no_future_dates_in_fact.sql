-- Singular test: No future-dated transactions may enter the clean fact table
SELECT transaction_id, transaction_date
FROM {{ ref('fct_sales') }}
WHERE transaction_date > CURRENT_DATE
