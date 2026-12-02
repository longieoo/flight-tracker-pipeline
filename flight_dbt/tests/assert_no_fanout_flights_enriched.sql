WITH stg_count AS (
    SELECT COUNT(*) AS n FROM {{ ref('stg_flights') }}
),
mart_count AS (
    SELECT COUNT(*) AS n FROM {{ ref('flights_enriched') }}
)
SELECT
    stg_count.n AS stg_rows,
    mart_count.n AS mart_rows
FROM stg_count
CROSS JOIN mart_count
WHERE stg_count.n != mart_count.n
