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


-- 1) เลือกเฉพาะ batch ที่ยังไม่ได้ประมวลผล (ใช้ index loaded_at ใน raw)
with new_batches as (
    select *
    from {{ source('source_open_meteo', 'air_quality') }}
    {% if is_incremental() %}
    where loaded_at > (select max(loaded_at) from {{ this }})
    {% endif %}
)

-- 2) แตก JSON เฉพาะแถวที่ผ่านการกรองแล้ว
{{ open_meteo_unnest_hourly('new_batches', [
    'pm10', 'pm2_5', 'carbon_monoxide', 'nitrogen_dioxide',
    'sulphur_dioxide', 'ozone', 'us_aqi',
]) }}