"""Open-Meteo hourly weather forecast: API -> RustFS -> raw (Postgres) -> staging (dbt)."""

from datetime import datetime, timedelta

from airflow.sdk import dag, task
from cosmos import DbtTaskGroup

from include.dbt_config import execution_config, profile_config, project_config, render_config
from include.open_meteo import fetch_to_s3, load_s3_to_raw

API_URL = "https://api.open-meteo.com/v1/forecast"
API_PARAMS = {
    "hourly": ",".join(
        [
            "temperature_2m",
            "relative_humidity_2m",
            "apparent_temperature",
            "precipitation",
            "weather_code",
            "wind_speed_10m",
        ]
    ),
    "past_days": 1,
    "forecast_days": 2,
    "timezone": "Asia/Bangkok",
}


@dag(
    dag_id="open_meteo_weather",
    schedule="5 * * * *",  # :05 every hour; aqi runs at :10 so they don't seed at the same time
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["open_meteo", "weather", "dbt"],
)
def open_meteo_weather():
    @task
    def ingest_to_rustfs(**context) -> str:
        return fetch_to_s3(API_URL, API_PARAMS, dataset="weather", run_id=context["run_id"])

    @task
    def load_to_raw(object_key: str) -> int:
        return load_s3_to_raw(object_key, table="open_meteo_weather")

    transform_stg = DbtTaskGroup(
        group_id="transform_stg",
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        # th_provinces is shared with the other open_meteo DAG; exclude its models so their
        # relationships tests to the seed aren't rendered here
        render_config=render_config(
            select=["th_provinces", "+stg_open_meteo__weather_hourly"],
            exclude=["tag:aqi"],
        ),
    )

    load_to_raw(ingest_to_rustfs()) >> transform_stg


open_meteo_weather()
