{{ config(materialized='view') }}

WITH source AS (
    SELECT * FROM {{ source('raw_data', 'AIRLINES_RAW') }}
),

cleaned AS (
    SELECT
        airline_id,
        NULLIF(TRIM(UPPER(icao)), '') AS icao_code,
        NULLIF(TRIM(UPPER(iata)), '') AS iata_code,
        NULLIF(TRIM(name), '') AS airline_name,
        NULLIF(TRIM(UPPER(callsign)), '') AS callsign,
        NULLIF(TRIM(country), '') AS country,
        UPPER(COALESCE(TRIM(active), 'N')) = 'Y' AS is_active
    FROM source
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao_code
            ORDER BY
                CASE WHEN is_active THEN 0 ELSE 1 END,
                CASE WHEN iata_code IS NOT NULL THEN 0 ELSE 1 END,
                airline_id ASC NULLS LAST
        ) AS rn
    FROM cleaned
    WHERE
        icao_code IS NOT NULL
        AND LENGTH(icao_code) = 3
        AND icao_code NOT IN ('N/A', '\\N', '---', 'UNK')
        AND is_active
)

SELECT
    icao_code,
    iata_code,
    airline_name,
    callsign,
    country,
    is_active
FROM deduplicated
WHERE rn = 1
