{{ config(materialized='view') }}

SELECT
    NULLIF(TRIM(UPPER(airport_ident)), '') AS airport_icao_code,
    {{ safe_cast('length_ft', 'INTEGER') }} AS length_ft,
    {{ safe_cast('width_ft', 'INTEGER') }} AS width_ft,
    NULLIF(TRIM(surface), '') AS surface,
    LOWER(COALESCE(CAST(lighted AS VARCHAR), '0')) IN ('1', 'true', 't', 'y') AS lighted,
    LOWER(COALESCE(CAST(closed AS VARCHAR), '0')) IN ('1', 'true', 't', 'y') AS closed
FROM {{ source('raw_data', 'RUNWAYS_RAW') }}
WHERE
    NULLIF(TRIM(airport_ident), '') IS NOT NULL
    AND LOWER(COALESCE(CAST(closed AS VARCHAR), '0')) IN ('0', 'false', 'f', 'n')
