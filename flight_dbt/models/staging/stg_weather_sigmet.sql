{{ config(materialized='view') }}

WITH latest_batch AS (
    SELECT
        RAW_DATA,
        LOAD_TIMESTAMP
    FROM {{ source('raw_data', 'WEATHER_SIGMET_RAW') }}
    WHERE LOAD_TIMESTAMP = (SELECT MAX(LOAD_TIMESTAMP) FROM {{ source('raw_data', 'WEATHER_SIGMET_RAW') }})
),

flattened AS (
    {{ flatten_json_array('latest_batch', 'RAW_DATA') }}
),

parsed AS (
    SELECT
        {{ json_str('flight_data', 'sigmet_id') }} AS sigmet_id,
        {{ json_str('flight_data', 'icao_id') }} AS icao_id,
        UPPER({{ json_str('flight_data', 'fir_id') }}) AS fir_id,
        {{ json_str('flight_data', 'fir_name') }} AS fir_name,
        UPPER({{ json_str('flight_data', 'hazard') }}) AS hazard,
        {{ json_str('flight_data', 'qualifier') }} AS qualifier,
        UPPER({{ json_str('flight_data', 'severity') }}) AS severity,
        COALESCE({{ json_int('flight_data', 'base_ft') }}, 0) AS base_ft,
        COALESCE({{ json_int('flight_data', 'top_ft') }}, 60000) AS top_ft,
        {{ parse_iso_timestamp(json_str('flight_data', 'valid_from')) }} AS valid_from,
        {{ parse_iso_timestamp(json_str('flight_data', 'valid_to')) }} AS valid_to,
        COALESCE({{ json_str('flight_data', 'weather_source') }}, 'aviationweather_isigmet') AS weather_source,
        {{ json_str('flight_data', 'polygon_geojson') }} AS polygon_geojson,
        {{ json_raw('flight_data', 'ring_coords') }} AS ring_coords,
        {{ json_raw('flight_data', 'edges') }} AS edges,
        LOAD_TIMESTAMP AS etl_load_timestamp
    FROM flattened
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY sigmet_id
            ORDER BY etl_load_timestamp DESC NULLS LAST
        ) AS rn
    FROM parsed
    WHERE
        sigmet_id IS NOT NULL
        AND polygon_geojson IS NOT NULL
)

SELECT
    sigmet_id,
    icao_id,
    fir_id,
    fir_name,
    hazard,
    qualifier,
    severity,
    base_ft,
    top_ft,
    valid_from,
    valid_to,
    weather_source,
    polygon_geojson,
    ring_coords,
    edges,
    etl_load_timestamp
FROM deduplicated
WHERE rn = 1
