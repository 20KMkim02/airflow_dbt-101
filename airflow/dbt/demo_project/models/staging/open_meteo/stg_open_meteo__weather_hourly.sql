{{ config(
    materialized='incremental',
    unique_key=['object_key', 'location_id', 'forecast_at'],
    incremental_strategy='merge',
    full_refresh=false,
    indexes=[
        {'columns': ['loaded_at']},
        {'columns': ['object_key', 'location_id', 'forecast_at'], 'unique': True},
    ],
) }}


{{ open_meteo_unnest_hourly(
    source('source_open_meteo', 'weather'),
    [
        'temperature_2m',
        'relative_humidity_2m',
        'apparent_temperature',
        'precipitation',
        'weather_code',
        'wind_speed_10m',
    ]
) }}
