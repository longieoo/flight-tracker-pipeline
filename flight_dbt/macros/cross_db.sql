{% macro flatten_json_array(source_cte, json_col) -%}
    {%- if target.type == 'snowflake' -%}
        SELECT
            f.value AS flight_data,
            LOAD_TIMESTAMP
        FROM {{ source_cte }},
        LATERAL FLATTEN(input => {{ json_col }}) f
    {%- else -%}
        SELECT
            UNNEST(CAST({{ json_col }} AS JSON[])) AS flight_data,
            LOAD_TIMESTAMP
        FROM {{ source_cte }}
        WHERE {{ json_col }} IS NOT NULL
    {%- endif -%}
{%- endmacro %}


{% macro safe_cast(expr, target_type) -%}
    {%- if target.type == 'snowflake' -%}
        TRY_CAST(CAST({{ expr }} AS VARCHAR) AS {{ target_type }})
    {%- else -%}
        TRY_CAST({{ expr }} AS {{ target_type }})
    {%- endif -%}
{%- endmacro %}


{% macro json_str(col, key) -%}
    {%- if target.type == 'snowflake' -%}
        NULLIF(TRIM({{ col }}:{{ key }}::STRING), '')
    {%- else -%}
        NULLIF(TRIM(json_extract_string({{ col }}, '$.{{ key }}')), '')
    {%- endif -%}
{%- endmacro %}


{% macro json_raw(col, key) -%}
    {%- if target.type == 'snowflake' -%}
        {{ col }}:{{ key }}
    {%- else -%}
        json_extract({{ col }}, '$.{{ key }}')
    {%- endif -%}
{%- endmacro %}


{% macro json_float(col, key) -%}
    {%- if target.type == 'snowflake' -%}
        TRY_CAST({{ col }}:{{ key }}::STRING AS FLOAT)
    {%- else -%}
        TRY_CAST(json_extract_string({{ col }}, '$.{{ key }}') AS DOUBLE)
    {%- endif -%}
{%- endmacro %}


{% macro json_int(col, key) -%}
    {%- if target.type == 'snowflake' -%}
        TRY_CAST({{ col }}:{{ key }}::STRING AS BIGINT)
    {%- else -%}
        TRY_CAST(json_extract_string({{ col }}, '$.{{ key }}') AS BIGINT)
    {%- endif -%}
{%- endmacro %}


{% macro json_bool(col, key) -%}
    {%- if target.type == 'snowflake' -%}
        TRY_CAST({{ col }}:{{ key }}::STRING AS BOOLEAN)
    {%- else -%}
        TRY_CAST(json_extract_string({{ col }}, '$.{{ key }}') AS BOOLEAN)
    {%- endif -%}
{%- endmacro %}


{% macro epoch_to_timestamp(expr) -%}
    {%- if target.type == 'snowflake' -%}
        TO_TIMESTAMP_NTZ({{ expr }})
    {%- else -%}
        CASE
            WHEN {{ expr }} IS NOT NULL
            THEN timezone('UTC', to_timestamp(CAST({{ expr }} AS DOUBLE)))
            ELSE NULL
        END
    {%- endif -%}
{%- endmacro %}


{% macro parse_iso_timestamp(expr) -%}
    {%- if target.type == 'snowflake' -%}
        TRY_TO_TIMESTAMP_NTZ(CAST({{ expr }} AS VARCHAR))
    {%- else -%}
        TRY_CAST({{ expr }} AS TIMESTAMP)
    {%- endif -%}
{%- endmacro %}


{% macro date_key_expr(ts_expr) -%}
    {%- if target.type == 'snowflake' -%}
        TO_NUMBER(TO_CHAR(CAST({{ ts_expr }} AS DATE), 'YYYYMMDD'))
    {%- else -%}
        CAST(strftime(CAST({{ ts_expr }} AS DATE), '%Y%m%d') AS INTEGER)
    {%- endif -%}
{%- endmacro %}


{% macro add_days(date_expr, days_expr) -%}
    {%- if target.type == 'snowflake' -%}
        DATEADD(day, {{ days_expr }}, {{ date_expr }})
    {%- else -%}
        CAST(({{ date_expr }} + CAST({{ days_expr }} AS INTEGER) * INTERVAL '1 day') AS DATE)
    {%- endif -%}
{%- endmacro %}


{% macro diff_minutes(later_ts, earlier_ts) -%}
    {%- if target.type == 'snowflake' -%}
        DATEDIFF(minute, {{ earlier_ts }}, {{ later_ts }})
    {%- else -%}
        date_diff('minute', {{ earlier_ts }}, {{ later_ts }})
    {%- endif -%}
{%- endmacro %}


{% macro agg_linestring_coords(lon_expr, lat_expr, order_expr) -%}
    {%- if target.type == 'snowflake' -%}
        LISTAGG('[' || CAST({{ lon_expr }} AS STRING) || ',' || CAST({{ lat_expr }} AS STRING) || ']', ',')
            WITHIN GROUP (ORDER BY {{ order_expr }})
    {%- else -%}
        string_agg('[' || CAST({{ lon_expr }} AS VARCHAR) || ',' || CAST({{ lat_expr }} AS VARCHAR) || ']', ',' ORDER BY {{ order_expr }})
    {%- endif -%}
{%- endmacro %}


{% macro iso_day_of_week(date_expr) -%}
    {%- if target.type == 'snowflake' -%}
        DAYOFWEEKISO({{ date_expr }})
    {%- else -%}
        EXTRACT(ISODOW FROM {{ date_expr }})
    {%- endif -%}
{%- endmacro %}


{% macro h3_cell(lat_expr, lon_expr, res=4) -%}
    {%- if target.type == 'snowflake' -%}
        H3_LATLNG_TO_CELL_STRING({{ lat_expr }}, {{ lon_expr }}, {{ res }})
    {%- else -%}
        CAST(ROUND({{ lat_expr }} * 2.0) / 2.0 AS VARCHAR) || ',' || CAST(ROUND({{ lon_expr }} * 2.0) / 2.0 AS VARCHAR)
    {%- endif -%}
{%- endmacro %}


{% macro utc_now() -%}
    {%- if target.type == 'snowflake' -%}
        CAST(CONVERT_TIMEZONE('UTC', CURRENT_TIMESTAMP()) AS TIMESTAMP_NTZ)
    {%- else -%}
        CAST(timezone('UTC', CURRENT_TIMESTAMP) AS TIMESTAMP)
    {%- endif -%}
{%- endmacro %}
