output "s3_bucket_arn" {
  value = aws_s3_bucket.flight_lake.arn
}

output "sqs_queue_url" {
  value = aws_sqs_queue.raw_events.id
}

output "sqs_dlq_arn" {
  value = aws_sqs_queue.raw_events_dlq.arn
}
