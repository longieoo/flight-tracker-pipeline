{{ config(materialized='view') }}

WITH deduplicated AS (
    SELECT
        NULLIF(TRIM(UPPER(code)), '') AS region_code,
        NULLIF(TRIM(UPPER(local_code)), '') AS local_code,
        NULLIF(TRIM(name), '') AS region_name,
        NULLIF(TRIM(UPPER(iso_country)), '') AS country_code,
        ROW_NUMBER() OVER (PARTITION BY NULLIF(TRIM(UPPER(code)), '') ORDER BY id ASC NULLS LAST) AS rn
    FROM {{ source('raw_data', 'REGIONS_RAW') }}
    WHERE NULLIF(TRIM(code), '') IS NOT NULL
)

SELECT
    region_code,
    local_code,
    region_name,
    country_code
FROM deduplicated
WHERE rn = 1
