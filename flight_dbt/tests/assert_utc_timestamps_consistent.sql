SELECT
    icao24,
    observation_time,
    etl_load_timestamp
FROM {{ ref('fct_flight_states') }}
WHERE
    {{ diff_minutes('observation_time', 'etl_load_timestamp') }} > 15
