{{ config(materialized='table') }}

WITH active AS (
    SELECT
        icao24,
        airline_icao_code,
        latitude,
        longitude,
        altitude_feet,
        velocity_kmh,
        on_ground,
        {{ h3_cell('latitude', 'longitude', 4) }} AS cell_id
    FROM {{ ref('flights_enriched') }}
    WHERE latitude IS NOT NULL AND longitude IS NOT NULL
)

SELECT
    CAST(cell_id AS VARCHAR) AS cell_id,
    CAST(COUNT(*) AS BIGINT) AS flight_count,
    CAST(SUM(CASE WHEN NOT on_ground THEN 1 ELSE 0 END) AS BIGINT) AS airborne_count,
    CAST(COUNT(DISTINCT airline_icao_code) AS BIGINT) AS unique_airlines,
    CAST(ROUND(AVG(latitude), 4) AS DOUBLE) AS center_lat,
    CAST(ROUND(AVG(longitude), 4) AS DOUBLE) AS center_lon,
    CAST(ROUND(AVG(altitude_feet), 0) AS DOUBLE) AS avg_altitude_feet,
    CAST(ROUND(AVG(velocity_kmh), 0) AS DOUBLE) AS avg_velocity_kmh
FROM active
GROUP BY cell_id
