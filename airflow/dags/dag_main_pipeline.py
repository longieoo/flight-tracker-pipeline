"""Airflow DAG chính v3.0: OpenSky States + AviationWeather (SIGMET/METAR) -> dbt snapshot/run/test trên Snowflake."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 10, 21),
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

EXTRACTOR_ENV = {
    "STORAGE_BACKEND": "{{ var.value.get('storage_backend', 's3') }}",
    "AWS_ENDPOINT_URL": "{{ var.value.get('aws_endpoint_url', '') }}",
    "STRICT_EXTRACTOR": "true",
    "ALLOW_SYNTHETIC_FALLBACK": "false",
    "AWS_ACCESS_KEY_ID": "{{ var.value.my_aws_access_key_id }}",
    "AWS_SECRET_ACCESS_KEY": "{{ var.value.my_aws_secret_key }}",
    "AWS_DEFAULT_REGION": "{{ var.value.get('aws_default_region', 'us-east-1') }}",
    "S3_BUCKET_NAME": "{{ var.value.s3_bucket_name }}",
    "OPENSKY_CLIENT_ID": "{{ var.value.get('opensky_client_id', '') }}",
    "OPENSKY_CLIENT_SECRET": "{{ var.value.get('opensky_client_secret', '') }}",
    "OPENSKY_BBOX": "{{ var.value.get('opensky_bbox', '0,95,30,130') }}",
}

DBT_SNOWFLAKE_ENV = {
    "DBT_TARGET": "dev_inline",
    "DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT": "{{ var.value.snowflake_account }}",
    "DBT_ENV_SECRET_SNOWFLAKE_USER": "{{ var.value.get('snowflake_user', 'FLIGHT_SVC_USER') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY": "{{ var.value.dbt_snowflake_private_key }}",
    "DBT_ENV_SECRET_SNOWFLAKE_ROLE": "{{ var.value.get('snowflake_role', 'FLIGHT_TRACKER_ROLE') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_DATABASE": "{{ var.value.get('snowflake_database', 'FLIGHT_TRACKER_DB') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_WAREHOUSE": "{{ var.value.get('snowflake_warehouse', 'FLIGHT_WH') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_SCHEMA": "{{ var.value.get('snowflake_schema', 'TRANSFORMED') }}",
}


def _make_dbt_task(task_id: str, dbt_subcommand: str) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image="flight-dbt:latest",
        auto_remove=True,
        network_mode="bridge",
        command=[dbt_subcommand, "--target", "dev_inline", "--project-dir", "/dbt_project", "--profiles-dir", "/root/.dbt"],
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        mount_tmp_dir=False,
        environment=DBT_SNOWFLAKE_ENV,
    )


with DAG(
    dag_id="main_pipeline_every_minute",
    default_args=DEFAULT_ARGS,
    description="Chạy mỗi 2 phút (tối ưu quota OpenSky): States + Live SIGMET/METAR -> dbt snapshot/run/test",
    schedule_interval="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["flight-data", "extract", "transform", "weather", "fast"],
) as dag:
    extract_states_task = DockerOperator(
        task_id="run_flight_extractor_states",
        image="flight-extractor:latest",
        auto_remove=True,
        network_mode="bridge",
        command="states",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        mount_tmp_dir=False,
        environment=EXTRACTOR_ENV,
    )

    extract_weather_task = DockerOperator(
        task_id="run_weather_sigmet_metar",
        image="flight-extractor:latest",
        auto_remove=True,
        network_mode="bridge",
        command="weather",
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        mount_tmp_dir=False,
        environment=EXTRACTOR_ENV,
    )

    dbt_snapshot_task = _make_dbt_task("run_dbt_snapshots", "snapshot")
    dbt_run_task = _make_dbt_task("run_dbt_models", "run")
    dbt_test_task = _make_dbt_task("run_dbt_tests", "test")

    [extract_states_task, extract_weather_task] >> dbt_run_task >> dbt_snapshot_task >> dbt_test_task
