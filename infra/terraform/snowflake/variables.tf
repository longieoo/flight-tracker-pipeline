variable "snowflake_organization" {
  type        = string
  description = "Snowflake Organization ID (ví dụ: LOGRBIS)"
}

variable "snowflake_account_name" {
  type        = string
  description = "Snowflake Account Name (ví dụ: FF02421)"
}

variable "snowflake_admin_user" {
  type        = string
  description = "Admin or Terraform service user configured with RSA key-pair"
}

variable "snowflake_private_key_pem" {
  type        = string
  sensitive   = true
  description = "PEM private key (nạp qua TF_VAR_snowflake_private_key_pem, không commit)"
}

variable "monthly_credit_quota" {
  type        = number
  default     = 20
  description = "Giới hạn credit hàng tháng bảo vệ tài khoản"
}
