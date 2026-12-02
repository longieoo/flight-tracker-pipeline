{{ config(materialized='table') }}

SELECT
    icao_code,
    iata_code,
    airport_name,
    airport_type,
    city,
    country_name,
    region_name,
    latitude_deg,
    longitude_deg,
    elevation_ft
FROM {{ ref('stg_airports') }}
