{{ config(materialized='view') }}

WITH ranked AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao24
            ORDER BY observation_time DESC NULLS LAST, etl_load_timestamp DESC NULLS LAST
        ) AS rn
    FROM {{ ref('int_flight_sessions') }}
)

SELECT
    icao24,
    flight_session_id,
    callsign,
    origin_country,
    time_position,
    last_contact,
    observation_time,
    longitude,
    latitude,
    altitude_meters,
    altitude_feet,
    on_ground,
    velocity_mps,
    velocity_kmh,
    velocity_knots,
    heading_degrees,
    vertical_rate_mps,
    geo_altitude_meters,
    squawk,
    spi,
    position_source_code,
    position_source,
    category_code,
    is_synthetic,
    etl_load_timestamp
FROM ranked
WHERE rn = 1
