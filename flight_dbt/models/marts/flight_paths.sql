{{ config(materialized='table') }}

WITH ordered_points AS (
    SELECT
        icao24,
        flight_session_id,
        callsign,
        observation_time,
        longitude,
        latitude,
        LAG(longitude) OVER (PARTITION BY flight_session_id ORDER BY observation_time ASC) AS prev_lon,
        LAG(latitude) OVER (PARTITION BY flight_session_id ORDER BY observation_time ASC) AS prev_lat
    FROM {{ ref('int_flight_sessions') }}
    WHERE
        longitude IS NOT NULL
        AND latitude IS NOT NULL
),

distinct_waypoints AS (
    SELECT
        icao24,
        flight_session_id,
        callsign,
        observation_time,
        longitude,
        latitude
    FROM ordered_points
    WHERE
        prev_lon IS NULL
        OR prev_lat IS NULL
        OR ABS(longitude - prev_lon) > 0.00001
        OR ABS(latitude - prev_lat) > 0.00001
),

aggregated AS (
    SELECT
        flight_session_id,
        MAX(icao24) AS icao24,
        MAX(callsign) AS callsign,
        COUNT(*) AS point_count,
        MIN(observation_time) AS start_time,
        MAX(observation_time) AS end_time,
        '[' || {{ agg_linestring_coords('longitude', 'latitude', 'observation_time ASC') }} || ']' AS coordinates_json
    FROM distinct_waypoints
    GROUP BY flight_session_id
    HAVING COUNT(*) >= 2
)

SELECT
    flight_session_id,
    icao24,
    callsign,
    point_count,
    start_time,
    end_time,
    coordinates_json,
    '{"type":"LineString","coordinates":' || coordinates_json || '}' AS geojson_linestring
    {%- if target.type == 'snowflake' %},
    TRY_TO_GEOGRAPHY('{"type":"LineString","coordinates":' || coordinates_json || '}') AS path_geography,
    ROUND(ST_LENGTH(TRY_TO_GEOGRAPHY('{"type":"LineString","coordinates":' || coordinates_json || '}')) / 1000.0, 2) AS distance_km
    {%- endif %}
FROM aggregated
