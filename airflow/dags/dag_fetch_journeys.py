"""Airflow DAG phụ v3.3: Thu thập hành trình chuyến bay (flights/all & ADSBdb) mỗi 15 phút."""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.docker.operators.docker import DockerOperator
from docker.types import Mount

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
    description="Chạy mỗi 15 phút để thu thập dữ liệu hành trình chuyến bay vào LocalStack S3",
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
        network_mode="airflow_default",
        mounts=[Mount(source="flight_lake_data", target="/data", type="volume")],
        mount_tmp_dir=False,
        command="journeys",
        environment={
            "DATA_DIR": "/data",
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
        },
    )
