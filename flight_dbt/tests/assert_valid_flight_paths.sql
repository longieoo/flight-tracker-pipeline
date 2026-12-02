SELECT
    flight_session_id,
    icao24,
    point_count,
    geojson_linestring
FROM {{ ref('flight_paths') }}
WHERE
    point_count < 2
    OR geojson_linestring IS NULL
    OR geojson_linestring NOT LIKE '{"type":"LineString","coordinates":[[%]]}'
