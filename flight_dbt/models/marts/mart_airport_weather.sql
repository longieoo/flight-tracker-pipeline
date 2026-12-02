{{ config(materialized='table') }}

WITH metar AS (
    SELECT * FROM {{ ref('stg_weather_metar') }}
),

airports AS (
    SELECT * FROM {{ ref('dim_airport') }}
),

departures AS (
    SELECT departure_icao AS airport_icao, COUNT(*) AS active_departures
    FROM {{ ref('flights_enriched') }}
    WHERE departure_icao IS NOT NULL
    GROUP BY 1
),

arrivals AS (
    SELECT arrival_icao AS airport_icao, COUNT(*) AS active_arrivals
    FROM {{ ref('flights_enriched') }}
    WHERE arrival_icao IS NOT NULL
    GROUP BY 1
)

SELECT
    m.airport_icao,
    ap.iata_code,
    ap.airport_name,
    ap.city,
    ap.country_name,
    ap.latitude_deg,
    ap.longitude_deg,
    m.obs_time,
    m.temp_c,
    m.dewpoint_c,
    m.wind_dir_deg,
    m.wind_speed_kt,
    m.visibility_raw,
    m.altimeter_hpa,
    m.flight_category,
    m.raw_metar,
    COALESCE(dep.active_departures, 0) AS active_departures,
    COALESCE(arr.active_arrivals, 0) AS active_arrivals,
    (COALESCE(dep.active_departures, 0) + COALESCE(arr.active_arrivals, 0)) AS total_tracked_traffic
FROM metar m
LEFT JOIN airports ap ON m.airport_icao = ap.icao_code
LEFT JOIN departures dep ON m.airport_icao = dep.airport_icao
LEFT JOIN arrivals arr ON m.airport_icao = arr.airport_icao
