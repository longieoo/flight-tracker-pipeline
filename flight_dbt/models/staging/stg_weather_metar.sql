{{ config(materialized='view') }}

WITH source AS (
    SELECT
        RAW_DATA,
        LOAD_TIMESTAMP
    FROM {{ source('raw_data', 'WEATHER_METAR_RAW') }}
),

flattened AS (
    {{ flatten_json_array('source', 'RAW_DATA') }}
),

parsed AS (
    SELECT
        UPPER({{ json_str('flight_data', 'icaoId') }}) AS airport_icao,
        {{ parse_iso_timestamp(json_str('flight_data', 'reportTime')) }} AS obs_time,
        {{ json_float('flight_data', 'temp') }} AS temp_c,
        {{ json_float('flight_data', 'dewp') }} AS dewpoint_c,
        {{ json_int('flight_data', 'wdir') }} AS wind_dir_deg,
        {{ json_int('flight_data', 'wspd') }} AS wind_speed_kt,
        {{ json_str('flight_data', 'visib') }} AS visibility_raw,
        {{ json_float('flight_data', 'altim') }} AS altimeter_hpa,
        UPPER(COALESCE({{ json_str('flight_data', 'fltCat') }}, 'VFR')) AS flight_category,
        {{ json_str('flight_data', 'rawOb') }} AS raw_metar,
        LOAD_TIMESTAMP AS etl_load_timestamp
    FROM flattened
),

deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY airport_icao
            ORDER BY obs_time DESC NULLS LAST, etl_load_timestamp DESC NULLS LAST
        ) AS rn
    FROM parsed
    WHERE airport_icao IS NOT NULL
)

SELECT
    airport_icao,
    obs_time,
    temp_c,
    dewpoint_c,
    wind_dir_deg,
    wind_speed_kt,
    visibility_raw,
    altimeter_hpa,
    flight_category,
    raw_metar,
    etl_load_timestamp
FROM deduplicated
WHERE rn = 1
