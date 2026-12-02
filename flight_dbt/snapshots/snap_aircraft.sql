{% snapshot snap_aircraft %}

{{
    config(
        target_schema='SNAPSHOTS',
        unique_key='icao24',
        strategy='check',
        check_cols=['registration', 'owner', 'operator', 'model'],
        invalidate_hard_deletes=False
    )
}}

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

{% endsnapshot %}
