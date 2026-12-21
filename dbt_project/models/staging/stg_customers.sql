WITH source AS (
    SELECT * FROM {{ source('raw', 'customers') }}
),

cleaned AS (
    SELECT
        NULLIF(UPPER(TRIM(customer_id)), '') AS customer_id,
        NULLIF(TRIM(customer_name), '') AS customer_name,
        NULLIF(LOWER(TRIM(email)), '') AS email,
        CASE
            WHEN LOWER(TRIM(segment)) = 'enterprise' THEN 'Enterprise'
            WHEN LOWER(TRIM(segment)) = 'smb' THEN 'SMB'
            WHEN LOWER(TRIM(segment)) = 'consumer' THEN 'Consumer'
            WHEN LOWER(TRIM(segment)) = 'wholesale' THEN 'Wholesale'
            ELSE NULLIF(TRIM(segment), '')
        END AS segment,
        CASE
            WHEN LOWER(TRIM(region)) = 'north' THEN 'North'
            WHEN LOWER(TRIM(region)) = 'south' THEN 'South'
            WHEN LOWER(TRIM(region)) = 'east' THEN 'East'
            WHEN LOWER(TRIM(region)) = 'west' THEN 'West'
            ELSE NULLIF(TRIM(region), '')
        END AS region,
        NULLIF(TRIM(country), '') AS country,
        COALESCE(
            TRY_CAST(TRY_STRPTIME(TRIM(signup_date), '%Y-%m-%d') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(signup_date), '%d/%m/%Y') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(signup_date), '%d-%m-%Y') AS DATE),
            TRY_CAST(TRY_STRPTIME(TRIM(signup_date), '%Y-%m-%d %H:%M:%S') AS DATE),
            TRY_CAST(TRIM(signup_date) AS DATE)
        ) AS signup_date,
        CASE
            WHEN LOWER(TRIM(is_active)) IN ('true', 'yes', 'y', '1') THEN TRUE
            WHEN LOWER(TRIM(is_active)) IN ('false', 'no', 'n', '0') THEN FALSE
            ELSE NULL
        END AS is_active,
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
            WHEN customer_id IS NOT NULL
                 AND ROW_NUMBER() OVER (
                     PARTITION BY customer_id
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
            CASE WHEN customer_id IS NULL THEN 'MISSING_CUSTOMER_ID' END,
            CASE WHEN customer_name IS NULL THEN 'MISSING_NAME' END,
            CASE WHEN email IS NOT NULL AND NOT REGEXP_MATCHES(email, '^[^@\s]+@[^@\s]+\.[^@\s]+$') THEN 'INVALID_EMAIL' END,
            CASE WHEN segment IS NULL OR segment NOT IN ('Enterprise', 'SMB', 'Consumer', 'Wholesale') THEN 'INVALID_SEGMENT' END,
            CASE WHEN region IS NULL OR region NOT IN ('North', 'South', 'East', 'West') THEN 'INVALID_REGION' END,
            CASE WHEN signup_date IS NULL THEN 'INVALID_SIGNUP_DATE' END,
            CASE WHEN is_duplicate_pk THEN 'DUPLICATE_PK' END
        )) AS dq_failure_reasons
    FROM deduped
)

SELECT
    customer_id,
    customer_name,
    email,
    segment,
    region,
    country,
    signup_date,
    COALESCE(is_active, TRUE) AS is_active,
    is_duplicate_pk,
    dq_failure_reasons,
    (dq_failure_reasons = '') AS is_valid_row,
    _source_file,
    _file_hash,
    _run_id,
    _row_num,
    _ingested_at
FROM validated
