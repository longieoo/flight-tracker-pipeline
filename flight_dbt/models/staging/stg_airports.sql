{{ config(materialized='view') }}

WITH airports AS (
    SELECT * FROM {{ source('raw_data', 'AIRPORTS_RAW') }}
),

countries AS (
    SELECT * FROM {{ ref('stg_countries') }}
),

regions AS (
    SELECT * FROM {{ ref('stg_regions') }}
),

normalized AS (
    SELECT
        ap.id AS airport_id,
        TRIM(UPPER(COALESCE(NULLIF(TRIM(ap.icao_code), ''), NULLIF(TRIM(ap.ident), '')))) AS icao_code,
        NULLIF(TRIM(UPPER(ap.iata_code)), '') AS iata_code,
        NULLIF(TRIM(ap.name), '') AS airport_name,
        LOWER(NULLIF(TRIM(ap.type), '')) AS airport_type,
        NULLIF(TRIM(ap.municipality), '') AS city,
        COALESCE(co.country_name, NULLIF(TRIM(ap.iso_country), '')) AS country_name,
        COALESCE(re.region_name, NULLIF(TRIM(ap.iso_region), '')) AS region_name,
        {{ safe_cast('ap.latitude_deg', 'DOUBLE') }} AS latitude_deg,
        {{ safe_cast('ap.longitude_deg', 'DOUBLE') }} AS longitude_deg,
        {{ safe_cast('ap.elevation_ft', 'INTEGER') }} AS elevation_ft
    FROM airports ap
    LEFT JOIN countries co
        ON TRIM(UPPER(ap.iso_country)) = co.country_code
    LEFT JOIN regions re
        ON TRIM(UPPER(ap.iso_region)) = re.region_code
    WHERE
        LOWER(COALESCE(ap.type, '')) != 'closed'
        AND COALESCE(NULLIF(TRIM(ap.icao_code), ''), NULLIF(TRIM(ap.ident), '')) IS NOT NULL
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao_code
            ORDER BY
                CASE airport_type
                    WHEN 'large_airport' THEN 1
                    WHEN 'medium_airport' THEN 2
                    WHEN 'small_airport' THEN 3
                    ELSE 4
                END,
                airport_id ASC NULLS LAST
        ) AS rn
    FROM normalized
    WHERE
        latitude_deg BETWEEN -90.0 AND 90.0
        AND longitude_deg BETWEEN -180.0 AND 180.0
)

SELECT
    icao_code,
    iata_code,
    airport_name,
    airport_type,
    city,
    country_name,
    region_name,
    latitude_deg,
    longitude_deg,
    elevation_ft
FROM deduplicated
WHERE rn = 1
