{#
    Open-Meteo returns hourly data as parallel arrays:
        {"hourly": {"time": [t0, t1, ...], "temperature_2m": [v0, v1, ...], ...}}
    This macro turns one raw row (one location, one fetch) into one row per hour.

    source_relation : source()/ref() of a raw.open_meteo_* table
    variables       : list of keys under payload->'hourly' to extract as numeric columns
#}


{% macro open_meteo_unnest_hourly(source_relation, variables) %}

select
    src.location_id,
    src.object_key,
    src.fetched_at,
    src.loaded_at,
    -- "time" is local time without offset; attach the payload timezone to get a real timestamptz
    h.ts::timestamp at time zone (src.payload ->> 'timezone') as forecast_at,
    
    {%- for var in variables %}
    (src.payload -> 'hourly' -> '{{ var }}' ->> (h.idx - 1)::int)::numeric as {{ var }}
    {{- "," if not loop.last }}
    {%- endfor %}

from {{ source_relation }} as src
cross join lateral jsonb_array_elements_text(src.payload -> 'hourly' -> 'time')
    with ordinality as h (ts, idx)
{% endmacro %}
