{{ config(materialized='table') }}

WITH flights AS (
    SELECT
        COUNT(*) AS total_flights,
        SUM(CASE WHEN NOT COALESCE(on_ground, FALSE) THEN 1 ELSE 0 END) AS airborne_flights,
        SUM(CASE WHEN route_status = 'verified_route' THEN 1 ELSE 0 END) AS verified_route_flights,
        SUM(CASE WHEN COALESCE(is_synthetic, FALSE) THEN 1 ELSE 0 END) AS synthetic_flights,
        MAX(last_update_time) AS latest_observation_utc
    FROM {{ ref('flights_enriched') }}
),

states AS (
    SELECT COUNT(*) AS total_fact_states FROM {{ ref('fct_flight_states') }}
),

paths AS (
    SELECT COUNT(*) AS total_flight_paths FROM {{ ref('flight_paths') }}
),

alerts AS (
    SELECT COUNT(*) AS total_weather_alerts FROM {{ ref('fct_weather_alerts') }}
),

metar AS (
    SELECT COUNT(*) AS total_airport_metar FROM {{ ref('mart_airport_weather') }}
),

hexgrid AS (
    SELECT COUNT(*) AS total_hexgrid_cells FROM {{ ref('mart_airspace_hexgrid') }}
)

SELECT
    CAST({{ utc_now() }} AS VARCHAR) AS checked_at_utc,
    CAST(COALESCE(f.total_flights, 0) AS BIGINT) AS total_flights,
    CAST(COALESCE(f.airborne_flights, 0) AS BIGINT) AS airborne_flights,
    CAST(COALESCE(f.verified_route_flights, 0) AS BIGINT) AS verified_route_flights,
    CAST(
        ROUND(
            CASE
                WHEN COALESCE(f.total_flights, 0) > 0
                THEN (COALESCE(f.verified_route_flights, 0) * 100.0) / f.total_flights
                ELSE 0.0
            END,
            2
        ) AS DOUBLE
    ) AS verified_route_pct,
    CAST(COALESCE(s.total_fact_states, 0) AS BIGINT) AS total_fact_states,
    CAST(COALESCE(p.total_flight_paths, 0) AS BIGINT) AS total_flight_paths,
    CAST(COALESCE(a.total_weather_alerts, 0) AS BIGINT) AS total_weather_alerts,
    CAST(COALESCE(m.total_airport_metar, 0) AS BIGINT) AS total_airport_metar,
    CAST(COALESCE(h.total_hexgrid_cells, 0) AS BIGINT) AS total_hexgrid_cells,
    CAST(COALESCE(f.synthetic_flights, 0) AS BIGINT) AS synthetic_flights,
    CAST(
        CASE
            WHEN f.latest_observation_utc IS NOT NULL
            THEN COALESCE({{ diff_minutes(utc_now(), 'f.latest_observation_utc') }}, 0)
            ELSE -1
        END AS BIGINT
    ) AS freshness_minutes,
    CAST(
        CASE
            WHEN COALESCE(f.total_flights, 0) = 0 THEN 'DEGRADED'
            WHEN COALESCE(f.synthetic_flights, 0) > 0 THEN 'WARN'
            ELSE 'HEALTHY'
        END AS VARCHAR
    ) AS health_status
FROM flights f
CROSS JOIN states s
CROSS JOIN paths p
CROSS JOIN alerts a
CROSS JOIN metar m
CROSS JOIN hexgrid h
