{{ config(materialized='table') }}

WITH active_flights AS (
    SELECT
        icao24,
        flight_session_id,
        callsign,
        airline_icao_code,
        airline_name,
        aircraft_model,
        departure_icao,
        arrival_icao,
        longitude,
        latitude,
        altitude_feet,
        velocity_kmh,
        heading_degrees,
        on_ground,
        last_update_time
    FROM {{ ref('flights_enriched') }}
    WHERE NOT on_ground
),

live_sigmets AS (
    SELECT
        sigmet_id AS zone_id,
        COALESCE(fir_name, fir_id, sigmet_id) || ' (' || hazard || COALESCE(' - ' || qualifier, '') || ')' AS zone_name,
        hazard AS hazard_type,
        severity,
        base_ft AS min_alt_ft,
        top_ft AS max_alt_ft,
        'AviationWeather Live ISIGMET (' || COALESCE(fir_id, '') || ')' AS zone_description,
        weather_source,
        polygon_geojson,
        edges
    FROM {{ ref('stg_weather_sigmet') }}
),

fallback_zones AS (
    SELECT
        zone_id,
        zone_name,
        hazard_type,
        severity,
        min_alt_ft,
        max_alt_ft,
        description AS zone_description,
        'seed_fallback' AS weather_source,
        polygon_geojson,
        NULL AS edges
    FROM {{ ref('weather_hazard_zones') }}
    WHERE NOT EXISTS (SELECT 1 FROM live_sigmets)
),

all_zones AS (
    SELECT zone_id, zone_name, hazard_type, severity, min_alt_ft, max_alt_ft, zone_description, weather_source, polygon_geojson FROM live_sigmets
    UNION ALL
    SELECT zone_id, zone_name, hazard_type, severity, min_alt_ft, max_alt_ft, zone_description, weather_source, polygon_geojson FROM fallback_zones
)

{% if target.type == 'snowflake' %}

SELECT
    fl.icao24,
    fl.flight_session_id,
    fl.callsign,
    fl.airline_icao_code,
    fl.airline_name,
    fl.aircraft_model,
    fl.departure_icao,
    fl.arrival_icao,
    fl.longitude,
    fl.latitude,
    fl.altitude_feet,
    fl.velocity_kmh,
    fl.heading_degrees,
    fl.last_update_time,
    z.zone_id,
    z.zone_name,
    z.hazard_type,
    z.severity,
    z.min_alt_ft,
    z.max_alt_ft,
    z.weather_source,
    z.zone_description
FROM active_flights fl
INNER JOIN all_zones z
    ON COALESCE(fl.altitude_feet, 0) BETWEEN z.min_alt_ft AND z.max_alt_ft
    AND TRY_TO_GEOGRAPHY(z.polygon_geojson) IS NOT NULL
    AND ST_INTERSECTS(
        TRY_TO_GEOGRAPHY(z.polygon_geojson),
        ST_MAKEPOINT(fl.longitude, fl.latitude)
    )

{% else %}

, live_edges AS (
    SELECT
        sigmet_id AS zone_id,
        UNNEST(CAST(edges AS JSON[])) AS edge_obj
    FROM {{ ref('stg_weather_sigmet') }}
    WHERE edges IS NOT NULL
),

all_edges AS (
    SELECT
        zone_id,
        CAST(json_extract_string(edge_obj, '$.lon1') AS DOUBLE) AS lon1,
        CAST(json_extract_string(edge_obj, '$.lat1') AS DOUBLE) AS lat1,
        CAST(json_extract_string(edge_obj, '$.lon2') AS DOUBLE) AS lon2,
        CAST(json_extract_string(edge_obj, '$.lat2') AS DOUBLE) AS lat2
    FROM live_edges
    UNION ALL
    SELECT
        e.zone_id,
        e.lon1,
        e.lat1,
        e.lon2,
        e.lat2
    FROM {{ ref('weather_hazard_edges') }} e
    WHERE NOT EXISTS (SELECT 1 FROM live_sigmets)
),

ray_crossings AS (
    SELECT
        fl.icao24,
        z.zone_id,
        COUNT(*) AS crossing_count
    FROM active_flights fl
    CROSS JOIN all_zones z
    INNER JOIN all_edges e ON z.zone_id = e.zone_id
    WHERE
        COALESCE(fl.altitude_feet, 0) BETWEEN z.min_alt_ft AND z.max_alt_ft
        AND (
            (e.lat1 > fl.latitude AND e.lat2 <= fl.latitude)
            OR (e.lat2 > fl.latitude AND e.lat1 <= fl.latitude)
        )
        AND fl.longitude < (
            (e.lon2 - e.lon1) * (fl.latitude - e.lat1) / NULLIF((e.lat2 - e.lat1), 0.0) + e.lon1
        )
    GROUP BY fl.icao24, z.zone_id
    HAVING MOD(COUNT(*), 2) = 1
)

SELECT
    fl.icao24,
    fl.flight_session_id,
    fl.callsign,
    fl.airline_icao_code,
    fl.airline_name,
    fl.aircraft_model,
    fl.departure_icao,
    fl.arrival_icao,
    fl.longitude,
    fl.latitude,
    fl.altitude_feet,
    fl.velocity_kmh,
    fl.heading_degrees,
    fl.last_update_time,
    z.zone_id,
    z.zone_name,
    z.hazard_type,
    z.severity,
    z.min_alt_ft,
    z.max_alt_ft,
    z.weather_source,
    z.zone_description
FROM ray_crossings rc
INNER JOIN active_flights fl ON rc.icao24 = fl.icao24
INNER JOIN all_zones z ON rc.zone_id = z.zone_id

{% endif %}
