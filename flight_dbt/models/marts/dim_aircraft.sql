{{ config(materialized='table') }}

SELECT
    icao24,
    registration,
    manufacturer_icao,
    manufacturer,
    model,
    owner,
    operator,
    operator_icao,
    year_built,
    category_description
FROM {{ ref('stg_aircraft') }}
