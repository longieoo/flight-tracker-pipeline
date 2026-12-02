"""Airflow DAG phụ: Thu thập hành trình chuyến bay (flights/all & ADSBdb) mỗi 15 phút."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator

DEFAULT_ARGS = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2025, 10, 21),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="flight_journeys_fetcher",
    default_args=DEFAULT_ARGS,
    description="Chạy mỗi 15 phút để thu thập dữ liệu hành trình chuyến bay",
    schedule_interval="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["flight-data", "extract", "slow"],
) as dag:
    extract_journeys_task = DockerOperator(
        task_id="run_flight_extractor_journeys",
        image="flight-extractor:latest",
        api_version="auto",
        auto_remove=True,
        docker_url="unix://var/run/docker.sock",
        network_mode="bridge",
        mount_tmp_dir=False,
        command="journeys",
        environment={
            "STORAGE_BACKEND": "s3",
            "STRICT_EXTRACTOR": "true",
            "ALLOW_SYNTHETIC_FALLBACK": "false",
            "AWS_ACCESS_KEY_ID": "{{ var.value.my_aws_access_key_id }}",
            "AWS_SECRET_ACCESS_KEY": "{{ var.value.my_aws_secret_key }}",
            "AWS_DEFAULT_REGION": "{{ var.value.get('aws_default_region', 'us-east-1') }}",
            "S3_BUCKET_NAME": "{{ var.value.s3_bucket_name }}",
            "OPENSKY_CLIENT_ID": "{{ var.value.get('opensky_client_id', '') }}",
            "OPENSKY_CLIENT_SECRET": "{{ var.value.get('opensky_client_secret', '') }}",
        },
    )
