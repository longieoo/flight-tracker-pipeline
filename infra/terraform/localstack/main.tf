terraform {
  required_version = ">= 1.6.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region                      = var.aws_region
  access_key                  = var.aws_access_key
  secret_key                  = var.aws_secret_key
  s3_use_path_style           = true
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    s3             = var.localstack_endpoint
    sqs            = var.localstack_endpoint
    secretsmanager = var.localstack_endpoint
    sts            = var.localstack_endpoint
  }
}

resource "aws_s3_bucket" "flight_lake" {
  bucket        = var.s3_bucket_name
  force_destroy = true
}

resource "aws_sqs_queue" "raw_events_dlq" {
  name                      = "${var.sqs_queue_name}-dlq"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "raw_events" {
  name                       = var.sqs_queue_name
  visibility_timeout_seconds = 60
  message_retention_seconds  = 86400
  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.raw_events_dlq.arn
    maxReceiveCount     = 3
  })
}

resource "aws_sqs_queue_policy" "allow_s3_events" {
  queue_url = aws_sqs_queue.raw_events.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AllowS3PublishToSQS"
        Effect    = "Allow"
        Principal = { Service = "s3.amazonaws.com" }
        Action    = "sqs:SendMessage"
        Resource  = aws_sqs_queue.raw_events.arn
        Condition = {
          ArnEquals = {
            "aws:SourceArn" = aws_s3_bucket.flight_lake.arn
          }
        }
      }
    ]
  })
}

resource "aws_s3_bucket_notification" "bronze_events" {
  bucket = aws_s3_bucket.flight_lake.id

  queue {
    queue_arn     = aws_sqs_queue.raw_events.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "bronze/"
  }

  depends_on = [aws_sqs_queue_policy.allow_s3_events]
}

resource "aws_secretsmanager_secret" "pipeline_config" {
  name                    = "flight-tracker/pipeline-config"
  description             = "Flight Tracker local lakehouse pipeline metadata"
  recovery_window_in_days = 0
}
