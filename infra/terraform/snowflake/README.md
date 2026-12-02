# Terraform IaC — Snowflake Enterprise Lakehouse

Khai báo dưới dạng Infrastructure as Code cho toàn bộ **Warehouse `FLIGHT_WH`**, **FinOps Resource Monitor**, **Database `FLIGHT_TRACKER_DB`**, **4 Schemas (`RAW`, `TRANSFORMED`, `SNAPSHOTS`, `GOVERNANCE`)**, **RBAC Role** và **Object Tags (`DATA_DOMAIN`, `DATA_TIER`)**.

```powershell
cd infra/terraform/snowflake
terraform init
terraform plan -var="snowflake_organization=..." -var="snowflake_account_name=..."
```
*(Truyền private key qua biến môi trường `TF_VAR_snowflake_private_key_pem`, tuyệt đối không commit vào Git).*
