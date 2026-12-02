{{ config(materialized='table') }}

SELECT
    icao_code,
    iata_code,
    airline_name,
    callsign,
    country,
    is_active
FROM {{ ref('stg_airlines') }}
