SELECT
    icao24,
    latitude,
    longitude
FROM {{ ref('flights_enriched') }}
WHERE
    latitude IS NULL
    OR longitude IS NULL
    OR latitude < -90.0
    OR latitude > 90.0
    OR longitude < -180.0
    OR longitude > 180.0
