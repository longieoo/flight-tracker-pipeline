{{ config(materialized='view') }}

WITH ordered AS (
    SELECT
        *,
        LAG(observation_time) OVER (
            PARTITION BY icao24
            ORDER BY observation_time ASC
        ) AS prev_obs_time,
        LAG(on_ground) OVER (
            PARTITION BY icao24
            ORDER BY observation_time ASC
        ) AS prev_on_ground
    FROM {{ ref('stg_flight_positions') }}
),

session_boundaries AS (
    SELECT
        *,
        CASE
            WHEN prev_obs_time IS NULL THEN 1
            WHEN {{ diff_minutes('observation_time', 'prev_obs_time') }} > 45 THEN 1
            WHEN on_ground != prev_on_ground THEN 1
            ELSE 0
        END AS is_new_session
    FROM ordered
),

sessionized AS (
    SELECT
        *,
        SUM(is_new_session) OVER (
            PARTITION BY icao24
            ORDER BY observation_time ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS session_seq
    FROM session_boundaries
)

SELECT
    icao24,
    icao24 || '_S' || CAST(session_seq AS VARCHAR) AS flight_session_id,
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
FROM sessionized
