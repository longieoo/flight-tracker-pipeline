variable "aws_region" {
  type    = string
  default = "us-east-1"
}

variable "localstack_endpoint" {
  type    = string
  default = "http://localhost:4566"
}

variable "aws_access_key" {
  type    = string
  default = "test"
}

variable "aws_secret_key" {
  type    = string
  default = "test"
}

variable "s3_bucket_name" {
  type    = string
  default = "flight-tracker-lake"
}

variable "sqs_queue_name" {
  type    = string
  default = "flight-raw-events-queue"
}
