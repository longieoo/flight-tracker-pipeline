"""Airflow DAG chính v3.3: Extract (OpenSky/Weather -> LocalStack S3) -> Load (SQS -> DuckDB/Snowflake) -> dbt (seed/run/snapshot/test)."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 10, 21),
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

SHARED_DATA_MOUNT = Mount(source="flight_lake_data", target="/data", type="volume")
DOCKER_NETWORK = "airflow_default"
DBT_TARGET_TEMPLATE = "{{ var.value.get('dbt_target', 'local') }}"

EXTRACTOR_ENV = {
    "DATA_DIR": "/data",
    "DUCKDB_PATH": "/data/warehouse/flight_tracker.duckdb",
    "STORAGE_BACKEND": "{{ var.value.get('storage_backend', 'localstack') }}",
    "AWS_ENDPOINT_URL": "{{ var.value.get('aws_endpoint_url', 'http://localstack:4566') }}",
    "STRICT_EXTRACTOR": "{{ var.value.get('strict_extractor', 'false') }}",
    "ALLOW_SYNTHETIC_FALLBACK": "{{ var.value.get('allow_synthetic_fallback', 'true') }}",
    "AWS_ACCESS_KEY_ID": "{{ var.value.get('my_aws_access_key_id', 'test') }}",
    "AWS_SECRET_ACCESS_KEY": "{{ var.value.get('my_aws_secret_key', 'test') }}",
    "AWS_DEFAULT_REGION": "{{ var.value.get('aws_default_region', 'us-east-1') }}",
    "S3_BUCKET_NAME": "{{ var.value.get('s3_bucket_name', 'flight-tracker-lake') }}",
    "OPENSKY_CLIENT_ID": "{{ var.value.get('opensky_client_id', '') }}",
    "OPENSKY_CLIENT_SECRET": "{{ var.value.get('opensky_client_secret', '') }}",
    "OPENSKY_BBOX": "{{ var.value.get('opensky_bbox', '0,95,30,130') }}",
    "ENABLE_SNOWFLAKE_SYNC": "{{ var.value.get('enable_snowflake_sync', 'false') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT": "{{ var.value.get('snowflake_account', '') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_USER": "{{ var.value.get('snowflake_user', 'FLIGHT_SVC_USER') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY": "{{ var.value.get('dbt_snowflake_private_key', '') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_ROLE": "{{ var.value.get('snowflake_role', 'FLIGHT_TRACKER_ROLE') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_DATABASE": "{{ var.value.get('snowflake_database', 'FLIGHT_TRACKER_DB') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_WAREHOUSE": "{{ var.value.get('snowflake_warehouse', 'FLIGHT_WH') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_SCHEMA": "{{ var.value.get('snowflake_schema', 'TRANSFORMED') }}",
}

DBT_ENV = {
    "DBT_TARGET": DBT_TARGET_TEMPLATE,
    "DUCKDB_PATH": "/data/warehouse/flight_tracker.duckdb",
    "DBT_ENV_SECRET_SNOWFLAKE_ACCOUNT": "{{ var.value.get('snowflake_account', 'placeholder-account') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_USER": "{{ var.value.get('snowflake_user', 'FLIGHT_SVC_USER') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_PRIVATE_KEY": "{{ var.value.get('dbt_snowflake_private_key', '') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_ROLE": "{{ var.value.get('snowflake_role', 'FLIGHT_TRACKER_ROLE') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_DATABASE": "{{ var.value.get('snowflake_database', 'FLIGHT_TRACKER_DB') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_WAREHOUSE": "{{ var.value.get('snowflake_warehouse', 'FLIGHT_WH') }}",
    "DBT_ENV_SECRET_SNOWFLAKE_SCHEMA": "{{ var.value.get('snowflake_schema', 'TRANSFORMED') }}",
}


def _make_extractor_task(task_id: str, cmd: str) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image="flight-extractor:latest",
        auto_remove=True,
        network_mode=DOCKER_NETWORK,
        mounts=[SHARED_DATA_MOUNT],
        command=cmd,
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        mount_tmp_dir=False,
        environment=EXTRACTOR_ENV,
    )


def _make_dbt_task(task_id: str, dbt_subcommand: str) -> DockerOperator:
    return DockerOperator(
        task_id=task_id,
        image="flight-dbt:latest",
        auto_remove=True,
        network_mode=DOCKER_NETWORK,
        mounts=[SHARED_DATA_MOUNT],
        command=[
            dbt_subcommand,
            "--target",
            DBT_TARGET_TEMPLATE,
            "--project-dir",
            "/dbt_project",
            "--profiles-dir",
            "/root/.dbt",
        ],
        docker_url="unix://var/run/docker.sock",
        api_version="auto",
        mount_tmp_dir=False,
        environment=DBT_ENV,
    )


with DAG(
    dag_id="main_pipeline_every_minute",
    default_args=DEFAULT_ARGS,
    description="End-to-End ELT: OpenSky + Live SIGMET/METAR -> LocalStack S3/SQS -> DuckDB/Snowflake -> dbt seed/run/snapshot/test",
    schedule_interval="*/2 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["flight-data", "extract", "load", "transform", "weather"],
) as dag:
    extract_states_task = _make_extractor_task("run_flight_extractor_states", "states")
    extract_weather_task = _make_extractor_task("run_weather_sigmet_metar", "weather")
    load_warehouse_task = _make_extractor_task("load_localstack_to_warehouse", "load")

    dbt_seed_task = _make_dbt_task("run_dbt_seed", "seed")
    dbt_run_task = _make_dbt_task("run_dbt_models", "run")
    dbt_snapshot_task = _make_dbt_task("run_dbt_snapshots", "snapshot")
    dbt_test_task = _make_dbt_task("run_dbt_tests", "test")

    [extract_states_task, extract_weather_task] >> load_warehouse_task >> dbt_seed_task >> dbt_run_task >> dbt_snapshot_task >> dbt_test_task
