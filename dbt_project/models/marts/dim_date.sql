WITH date_spine AS (
    SELECT
        UNNEST(GENERATE_SERIES(DATE '2025-01-01', DATE '2026-12-31', INTERVAL 1 DAY))::DATE AS date_day
)

SELECT
    date_day,
    CAST(STRFTIME(date_day, '%Y%m%d') AS INTEGER) AS date_key,
    EXTRACT(YEAR FROM date_day) AS year,
    EXTRACT(QUARTER FROM date_day) AS quarter,
    EXTRACT(MONTH FROM date_day) AS month,
    STRFTIME(date_day, '%B') AS month_name,
    STRFTIME(date_day, '%Y-%m') AS year_month,
    EXTRACT(DAY FROM date_day) AS day_of_month,
    EXTRACT(ISODOW FROM date_day) AS day_of_week_num,
    STRFTIME(date_day, '%A') AS day_name,
    CASE WHEN EXTRACT(ISODOW FROM date_day) IN (6, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM date_spine
