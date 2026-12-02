{{ config(materialized='view') }}

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'AIRCRAFT_RAW') }}
),

cleaned AS (
    SELECT
        LOWER(NULLIF(TRIM(icao24), '')) AS icao24,
        NULLIF(TRIM(UPPER(registration)), '') AS registration,
        NULLIF(TRIM(UPPER(manufacturerIcao)), '') AS manufacturer_icao,
        NULLIF(TRIM(manufacturerName), '') AS manufacturer,
        NULLIF(TRIM(model), '') AS model,
        NULLIF(TRIM(owner), '') AS owner,
        NULLIF(TRIM(operator), '') AS operator,
        NULLIF(TRIM(UPPER(operatorIcao)), '') AS operator_icao,
        {{ safe_cast("NULLIF(TRIM(CAST(built AS VARCHAR)), '')", "INTEGER") }} AS year_built,
        NULLIF(TRIM(categoryDescription), '') AS category_description
    FROM source
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao24
            ORDER BY
                CASE WHEN model IS NOT NULL THEN 0 ELSE 1 END,
                CASE WHEN manufacturer IS NOT NULL THEN 0 ELSE 1 END
        ) AS rn
    FROM cleaned
    WHERE icao24 IS NOT NULL
)

SELECT
    icao24,
    registration,
    manufacturer_icao,
    manufacturer,
    model,
    owner,
    operator,
    operator_icao,
    year_built,
    category_description
FROM deduplicated
WHERE rn = 1
