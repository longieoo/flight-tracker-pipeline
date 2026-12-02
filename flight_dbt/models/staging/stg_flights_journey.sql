{{ config(materialized='view') }}

WITH source AS (
    SELECT
        RAW_DATA,
        LOAD_TIMESTAMP
    FROM {{ source('raw_data', 'FLIGHTS_JOURNEY_RAW') }}
),

flattened AS (
    {{ flatten_json_array('source', 'RAW_DATA') }}
),

parsed AS (
    SELECT
        LOWER({{ json_str('flight_data', 'icao24') }}) AS icao24,
        UPPER({{ json_str('flight_data', 'callsign') }}) AS callsign,
        UPPER({{ json_str('flight_data', 'estDepartureAirport') }}) AS est_departure_airport_icao,
        UPPER({{ json_str('flight_data', 'estArrivalAirport') }}) AS est_arrival_airport_icao,
        {{ epoch_to_timestamp(json_int('flight_data', 'firstSeen')) }} AS first_seen_timestamp,
        {{ epoch_to_timestamp(json_int('flight_data', 'lastSeen')) }} AS last_seen_timestamp,
        COALESCE({{ json_str('flight_data', 'source') }}, 'opensky') AS journey_source,
        LOAD_TIMESTAMP AS etl_load_timestamp
    FROM flattened
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao24
            ORDER BY
                CASE WHEN est_departure_airport_icao IS NOT NULL AND est_arrival_airport_icao IS NOT NULL THEN 0 ELSE 1 END,
                last_seen_timestamp DESC NULLS LAST,
                etl_load_timestamp DESC NULLS LAST
        ) AS rn
    FROM parsed
    WHERE icao24 IS NOT NULL
)

SELECT
    icao24,
    callsign,
    est_departure_airport_icao,
    est_arrival_airport_icao,
    first_seen_timestamp,
    last_seen_timestamp,
    journey_source
FROM deduplicated
WHERE rn = 1
