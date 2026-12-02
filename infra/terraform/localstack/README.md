# Terraform IaC — LocalStack Community Lakehouse

Quản lý khai báo hạ tầng **S3 Data Lake**, **SQS Queue + Dead Letter Queue (DLQ)**, **S3 Event Notification (`bronze/`)** và **Secrets Manager** trên LocalStack Community (`:4566`).

```powershell
docker compose -f docker-compose.lakehouse.yaml up -d
cd infra/terraform/localstack
terraform init
terraform apply -auto-approve
```
