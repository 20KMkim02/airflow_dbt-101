"""Open-Meteo hourly air quality: API -> RustFS -> raw (Postgres) -> staging (dbt)."""
import logging
from datetime import datetime, timedelta

from airflow.sdk import dag, task
from cosmos import DbtTaskGroup

from include.dbt_config import execution_config, profile_config, project_config, render_config
from include.open_meteo import fetch_to_s3, load_s3_to_raw

API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
API_PARAMS = {
    "hourly": ",".join(
        [
            "pm10",
            "pm2_5",
            "carbon_monoxide",
            "nitrogen_dioxide",
            "sulphur_dioxide",
            "ozone",
            "us_aqi",
        ]
    ),
    "past_days": 1,
    "forecast_days": 2,
    "timezone": "Asia/Bangkok",
}


@dag(
    dag_id="open_meteo_aqi",
    schedule="10 * * * *",
    start_date=datetime(2026, 10, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["open_meteo", "aqi", "dbt"],
)
def open_meteo_aqi():
    @task
    def ingest_to_rustfs(**context) -> str:
        logging.info("Fetching Open-Meteo air quality data to RustFS")
        return fetch_to_s3(API_URL, API_PARAMS, dataset="air_quality", run_id=context["run_id"])

    @task
    def load_to_raw(object_key: str) -> int:
        logging.info("Loading data to raw table")
        return load_s3_to_raw(object_key, table="open_meteo_air_quality")

    transform_stg = DbtTaskGroup(
        group_id="transform_stg",
        # config section
        project_config=project_config,
        profile_config=profile_config,
        execution_config=execution_config,
        # end of config section
        
        # th_provinces is shared with the other open_meteo DAG; exclude its models so their
        # relationships tests to the seed aren't rendered here
        render_config=render_config(
            select=["th_provinces", "+stg_open_meteo__air_quality_hourly"],
            exclude=["tag:weather"],
        ),
    )

    ingested_data = ingest_to_rustfs()
    loaded_rows = load_to_raw(ingested_data)
    loaded_rows >> transform_stg



open_meteo_aqi()
