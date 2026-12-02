{{ config(materialized='view') }}

WITH source AS (
    SELECT
        RAW_DATA,
        LOAD_TIMESTAMP
    FROM {{ source('raw_data', 'FLIGHTS_RAW') }}
),

flattened AS (
    {{ flatten_json_array('source', 'RAW_DATA') }}
),

parsed AS (
    SELECT
        LOWER({{ json_str('flight_data', 'icao24') }}) AS icao24,
        UPPER({{ json_str('flight_data', 'callsign') }}) AS callsign,
        {{ json_str('flight_data', 'origin_country') }} AS origin_country,
        {{ epoch_to_timestamp(json_int('flight_data', 'time_position')) }} AS time_position,
        {{ epoch_to_timestamp(json_int('flight_data', 'last_contact')) }} AS last_contact,
        {{ json_float('flight_data', 'longitude') }} AS longitude,
        {{ json_float('flight_data', 'latitude') }} AS latitude,
        {{ json_float('flight_data', 'baro_altitude') }} AS altitude_meters,
        COALESCE({{ json_bool('flight_data', 'on_ground') }}, FALSE) AS on_ground,
        {{ json_float('flight_data', 'velocity') }} AS velocity_mps,
        {{ json_float('flight_data', 'true_track') }} AS heading_degrees,
        {{ json_float('flight_data', 'vertical_rate') }} AS vertical_rate_mps,
        {{ json_float('flight_data', 'geo_altitude') }} AS geo_altitude_meters,
        {{ json_str('flight_data', 'squawk') }} AS squawk,
        COALESCE({{ json_bool('flight_data', 'spi') }}, FALSE) AS spi,
        {{ json_int('flight_data', 'position_source') }} AS position_source_code,
        {{ json_int('flight_data', 'category') }} AS category_code,
        COALESCE({{ json_bool('flight_data', 'is_synthetic') }}, FALSE) AS is_synthetic,
        LOAD_TIMESTAMP AS etl_load_timestamp
    FROM flattened
),

enriched AS (
    SELECT
        icao24,
        callsign,
        origin_country,
        time_position,
        last_contact,
        COALESCE(time_position, last_contact, etl_load_timestamp) AS observation_time,
        longitude,
        latitude,
        altitude_meters,
        (altitude_meters * 3.28084) AS altitude_feet,
        on_ground,
        velocity_mps,
        (velocity_mps * 3.6) AS velocity_kmh,
        (velocity_mps * 1.94384) AS velocity_knots,
        heading_degrees,
        vertical_rate_mps,
        geo_altitude_meters,
        squawk,
        spi,
        position_source_code,
        CASE position_source_code
            WHEN 0 THEN 'ADS-B'
            WHEN 1 THEN 'ASTERIX'
            WHEN 2 THEN 'MLAT'
            WHEN 3 THEN 'FLARM'
            ELSE 'Unknown'
        END AS position_source,
        category_code,
        is_synthetic,
        etl_load_timestamp
    FROM parsed
    WHERE
        icao24 IS NOT NULL
        AND longitude IS NOT NULL
        AND latitude IS NOT NULL
        AND longitude BETWEEN -180.0 AND 180.0
        AND latitude BETWEEN -90.0 AND 90.0
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao24, observation_time
            ORDER BY etl_load_timestamp DESC NULLS LAST
        ) AS rn
    FROM enriched
)

SELECT
    icao24,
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
FROM deduplicated
WHERE rn = 1
