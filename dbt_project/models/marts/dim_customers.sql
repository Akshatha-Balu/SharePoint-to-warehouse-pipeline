SELECT
    customer_id,
    customer_name,
    email,
    segment,
    region,
    country,
    signup_date,
    is_active,
    _source_file,
    _ingested_at
FROM {{ ref('stg_customers') }}
WHERE is_valid_row
  AND NOT is_duplicate_pk
