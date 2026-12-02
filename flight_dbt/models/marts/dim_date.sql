{{ config(materialized='table') }}

WITH RECURSIVE date_bounds AS (
    SELECT
        COALESCE(MIN(CAST(observation_time AS DATE)), CURRENT_DATE) AS min_dt,
        COALESCE(MAX(CAST(observation_time AS DATE)), CURRENT_DATE) AS max_dt
    FROM {{ ref('stg_flight_positions') }}
),

date_spine AS (
    SELECT {{ add_days('min_dt', -7) }} AS dt
    FROM date_bounds
    UNION ALL
    SELECT {{ add_days('ds.dt', 1) }} AS dt
    FROM date_spine ds
    CROSS JOIN date_bounds db
    WHERE ds.dt < {{ add_days('db.max_dt', 1) }}
)

SELECT
    CAST({{ date_key_expr('dt') }} AS INTEGER) AS date_key,
    CAST(dt AS DATE) AS date,
    CAST(EXTRACT(YEAR FROM dt) AS INTEGER) AS year,
    CAST(EXTRACT(QUARTER FROM dt) AS INTEGER) AS quarter,
    CAST(EXTRACT(MONTH FROM dt) AS INTEGER) AS month,
    CAST(
        CASE CAST(EXTRACT(MONTH FROM dt) AS INTEGER)
            WHEN 1 THEN 'Jan' WHEN 2 THEN 'Feb' WHEN 3 THEN 'Mar'
            WHEN 4 THEN 'Apr' WHEN 5 THEN 'May' WHEN 6 THEN 'Jun'
            WHEN 7 THEN 'Jul' WHEN 8 THEN 'Aug' WHEN 9 THEN 'Sep'
            WHEN 10 THEN 'Oct' WHEN 11 THEN 'Nov' WHEN 12 THEN 'Dec'
        END AS VARCHAR
    ) AS month_abbr,
    CAST(EXTRACT(DAY FROM dt) AS INTEGER) AS day,
    CAST({{ iso_day_of_week('dt') }} AS INTEGER) AS dow_iso,
    CAST(
        CASE CAST({{ iso_day_of_week('dt') }} AS INTEGER)
            WHEN 1 THEN 'Mon' WHEN 2 THEN 'Tue' WHEN 3 THEN 'Wed'
            WHEN 4 THEN 'Thu' WHEN 5 THEN 'Fri' WHEN 6 THEN 'Sat' WHEN 7 THEN 'Sun'
        END AS VARCHAR
    ) AS dow_abbr,
    CAST((CAST({{ iso_day_of_week('dt') }} AS INTEGER) IN (6, 7)) AS BOOLEAN) AS is_weekend
FROM date_spine
