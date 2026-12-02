{{
    config(
        materialized='incremental',
        incremental_strategy='merge' if target.type == 'snowflake' else 'delete+insert',
        unique_key=['icao24', 'observation_time']
    )
}}

WITH positions AS (
    SELECT * FROM {{ ref('int_flight_sessions') }}
    {% if is_incremental() %}
    WHERE observation_time >= (
        SELECT COALESCE(MAX(observation_time), CAST('1970-01-01 00:00:00' AS TIMESTAMP))
        FROM {{ this }}
    )
    {% endif %}
),

journeys AS (
    SELECT * FROM {{ ref('stg_flights_journey') }}
),

aircraft AS (
    SELECT * FROM {{ ref('stg_aircraft') }}
)

SELECT
    {{ date_key_expr('fp.observation_time') }} AS date_key,
    fp.icao24,
    fp.flight_session_id,
    COALESCE(
        CASE
            WHEN fp.callsign IS NOT NULL AND LENGTH(fp.callsign) >= 3
            THEN UPPER(SUBSTR(fp.callsign, 1, 3))
        END,
        ac.operator_icao
    ) AS airline_icao,
    j.est_departure_airport_icao AS departure_airport_icao,
    j.est_arrival_airport_icao AS arrival_airport_icao,
    fp.callsign,
    fp.origin_country,
    fp.observation_time,
    fp.time_position,
    fp.last_contact,
    fp.etl_load_timestamp,
    fp.latitude,
    fp.longitude,
    fp.altitude_meters,
    fp.altitude_feet,
    fp.geo_altitude_meters,
    fp.velocity_mps,
    fp.velocity_kmh,
    fp.velocity_knots,
    fp.vertical_rate_mps,
    fp.heading_degrees,
    fp.on_ground,
    fp.squawk,
    fp.spi,
    fp.position_source_code,
    fp.position_source,
    fp.category_code,
    fp.is_synthetic
FROM positions fp
LEFT JOIN journeys j ON fp.icao24 = j.icao24
LEFT JOIN aircraft ac ON fp.icao24 = ac.icao24
