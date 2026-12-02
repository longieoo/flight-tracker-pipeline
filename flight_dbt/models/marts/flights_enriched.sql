{{ config(materialized='table') }}

WITH flights AS (
    SELECT
        *,
        CASE
            WHEN callsign IS NOT NULL AND LENGTH(TRIM(callsign)) >= 3
            THEN UPPER(SUBSTR(TRIM(callsign), 1, 3))
            ELSE NULL
        END AS callsign_airline_code
    FROM {{ ref('stg_flights') }}
),

journeys AS (
    SELECT * FROM {{ ref('stg_flights_journey') }}
),

aircraft AS (
    SELECT * FROM {{ ref('stg_aircraft') }}
),

airlines AS (
    SELECT * FROM {{ ref('stg_airlines') }}
),

airports AS (
    SELECT * FROM {{ ref('stg_airports') }}
),

resolved_routes AS (
    SELECT
        fl.*,
        COALESCE(fl.callsign_airline_code, ac.operator_icao) AS resolved_airline_icao,
        ac.registration,
        ac.manufacturer,
        ac.model AS aircraft_model,
        ac.year_built,
        ac.owner AS aircraft_owner,
        ac.category_description AS aircraft_category,
        (j.est_departure_airport_icao IS NULL OR j.est_arrival_airport_icao IS NULL) AS is_missing_real_route,
        {% if var('enable_demo_route_fallback', false) %}
        COALESCE(
            j.est_departure_airport_icao,
            CASE
                WHEN fl.icao24 LIKE '888%' OR fl.icao24 LIKE '440%' THEN 'VVNB'
                WHEN fl.origin_country = 'Vietnam' THEN 'VVTS'
                ELSE 'WSSS'
            END
        ) AS resolved_dep_icao,
        COALESCE(
            j.est_arrival_airport_icao,
            CASE
                WHEN fl.icao24 LIKE '888%' OR fl.icao24 LIKE '440%' THEN 'VVTS'
                WHEN fl.origin_country = 'Vietnam' THEN 'VVDN'
                ELSE 'VTBS'
            END
        ) AS resolved_arr_icao
        {% else %}
        j.est_departure_airport_icao AS resolved_dep_icao,
        j.est_arrival_airport_icao AS resolved_arr_icao
        {% endif %}
    FROM flights fl
    LEFT JOIN journeys j ON fl.icao24 = j.icao24
    LEFT JOIN aircraft ac ON fl.icao24 = ac.icao24
)

SELECT
    rr.icao24,
    rr.flight_session_id,
    rr.callsign,
    rr.origin_country,
    rr.observation_time AS last_update_time,
    rr.on_ground,
    rr.is_synthetic,
    rr.squawk,
    rr.velocity_kmh,
    rr.velocity_knots,
    rr.altitude_meters,
    rr.altitude_feet,
    rr.vertical_rate_mps,
    rr.heading_degrees,
    rr.position_source,
    rr.category_code,
    CASE
        WHEN rr.on_ground THEN 'On Ground'
        WHEN rr.vertical_rate_mps >= 2.0 THEN 'Climbing'
        WHEN rr.vertical_rate_mps <= -2.0 THEN 'Descending'
        WHEN COALESCE(rr.altitude_feet, 0) >= 20000 THEN 'Cruising'
        ELSE 'Airborne'
    END AS flight_phase,

    rr.registration,
    rr.manufacturer,
    rr.aircraft_model,
    rr.year_built,
    rr.aircraft_owner,
    rr.aircraft_category,

    rr.resolved_airline_icao AS airline_icao_code,
    al.airline_name,
    al.country AS airline_country,

    rr.resolved_dep_icao AS departure_icao,
    dep_ap.airport_name AS departure_airport,
    dep_ap.city AS departure_city,
    dep_ap.country_name AS departure_country,
    dep_ap.latitude_deg AS departure_lat,
    dep_ap.longitude_deg AS departure_lon,

    rr.resolved_arr_icao AS arrival_icao,
    arr_ap.airport_name AS arrival_airport,
    arr_ap.city AS arrival_city,
    arr_ap.country_name AS arrival_country,
    arr_ap.latitude_deg AS arrival_lat,
    arr_ap.longitude_deg AS arrival_lon,

    {% if var('enable_demo_route_fallback', false) %}
    rr.is_missing_real_route AS is_demo_route,
    CASE
        WHEN NOT rr.is_missing_real_route THEN 'verified_route'
        ELSE 'demo_fallback'
    END AS route_status,
    {% else %}
    FALSE AS is_demo_route,
    CASE
        WHEN rr.resolved_dep_icao IS NOT NULL AND rr.resolved_arr_icao IS NOT NULL THEN 'verified_route'
        ELSE 'unassigned'
    END AS route_status,
    {% endif %}

    rr.longitude,
    rr.latitude
FROM resolved_routes rr
LEFT JOIN airlines al ON rr.resolved_airline_icao = al.icao_code
LEFT JOIN airports dep_ap ON rr.resolved_dep_icao = dep_ap.icao_code
LEFT JOIN airports arr_ap ON rr.resolved_arr_icao = arr_ap.icao_code
