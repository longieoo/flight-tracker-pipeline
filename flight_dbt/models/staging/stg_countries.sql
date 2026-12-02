{{ config(materialized='view') }}

WITH deduplicated AS (
    SELECT
        NULLIF(TRIM(UPPER(code)), '') AS country_code,
        NULLIF(TRIM(name), '') AS country_name,
        ROW_NUMBER() OVER (PARTITION BY NULLIF(TRIM(UPPER(code)), '') ORDER BY id ASC NULLS LAST) AS rn
    FROM {{ source('raw_data', 'COUNTRIES_RAW') }}
    WHERE NULLIF(TRIM(code), '') IS NOT NULL
)

SELECT
    country_code,
    country_name
FROM deduplicated
WHERE rn = 1
