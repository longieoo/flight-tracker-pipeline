"""Idempotent provisioning cho LocalStack AWS Lakehouse (S3 + SQS + Event Notification + Secrets Manager)."""

from __future__ import annotations

import json
import os
import time
from typing import Any

import boto3
from botocore.exceptions import ClientError

LOCALSTACK_ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566").strip() or "http://localhost:4566"
AWS_REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1").strip() or "us-east-1"
BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "flight-tracker-lake").strip() or "flight-tracker-lake"
DLQ_NAME = "flight-raw-events-dlq"
QUEUE_NAME = "flight-raw-events-queue"
SECRET_NAME = "flight-tracker/runtime"


def _boto_client(service: str) -> Any:
    return boto3.client(
        service,
        endpoint_url=LOCALSTACK_ENDPOINT,
        region_name=AWS_REGION,
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test") or "test",
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test") or "test",
    )


def wait_for_localstack(timeout_s: int = 60) -> None:
    import requests

    deadline = time.time() + timeout_s
    health_url = f"{LOCALSTACK_ENDPOINT.rstrip('/')}/_localstack/health"
    while time.time() < deadline:
        try:
            r = requests.get(health_url, timeout=3)
            if r.status_code == 200:
                services = r.json().get("services", {})
                if services.get("s3") in {"available", "running"} and services.get("sqs") in {"available", "running"}:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"LocalStack không sẵn sàng tại {health_url} sau {timeout_s}s")


def ensure_bucket(s3: Any, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError:
        s3.create_bucket(Bucket=bucket)
    s3.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={"Status": "Enabled"})


def ensure_queues(sqs: Any) -> tuple[str, str, str]:
    dlq_url = sqs.create_queue(QueueName=DLQ_NAME)["QueueUrl"]
    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    redrive_policy = json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"})
    queue_url = sqs.create_queue(
        QueueName=QUEUE_NAME,
        Attributes={
            "RedrivePolicy": redrive_policy,
            "VisibilityTimeout": "60",
            "ReceiveMessageWaitTimeSeconds": "2",
        },
    )["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    return queue_url, queue_arn, dlq_arn


def ensure_s3_event_notification(s3: Any, bucket: str, queue_arn: str) -> None:
    s3.put_bucket_notification_configuration(
        Bucket=bucket,
        NotificationConfiguration={
            "QueueConfigurations": [
                {
                    "Id": "bronze-object-created-to-sqs",
                    "QueueArn": queue_arn,
                    "Events": ["s3:ObjectCreated:*"],
                    "Filter": {"Key": {"FilterRules": [{"Name": "prefix", "Value": "bronze/"}]}},
                }
            ]
        },
    )


def ensure_runtime_secret(sm: Any, bucket: str, queue_url: str) -> None:
    secret_payload = json.dumps(
        {
            "environment": "localstack-lakehouse",
            "s3_bucket": bucket,
            "sqs_queue_url": queue_url,
            "region": AWS_REGION,
            "endpoint": LOCALSTACK_ENDPOINT,
        }
    )
    try:
        sm.describe_secret(SecretId=SECRET_NAME)
        sm.put_secret_value(SecretId=SECRET_NAME, SecretString=secret_payload)
    except ClientError:
        sm.create_secret(
            Name=SECRET_NAME,
            Description="Runtime metadata cho Flight Tracker Lakehouse",
            SecretString=secret_payload,
        )


def provision_all() -> dict[str, str]:
    wait_for_localstack()
    s3 = _boto_client("s3")
    sqs = _boto_client("sqs")
    sm = _boto_client("secretsmanager")

    ensure_bucket(s3, BUCKET_NAME)
    queue_url, queue_arn, dlq_arn = ensure_queues(sqs)
    ensure_s3_event_notification(s3, BUCKET_NAME, queue_arn)
    ensure_runtime_secret(sm, BUCKET_NAME, queue_url)

    return {
        "endpoint": LOCALSTACK_ENDPOINT,
        "bucket": BUCKET_NAME,
        "queue_url": queue_url,
        "queue_arn": queue_arn,
        "dlq_arn": dlq_arn,
        "secret_name": SECRET_NAME,
    }


if __name__ == "__main__":
    info = provision_all()
    print("LocalStack Lakehouse provisioned:", json.dumps(info, indent=2))
