terraform {
  required_version = ">= 1.6.0"
  required_providers {
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.99"
    }
  }
}

provider "snowflake" {
  organization_name = var.snowflake_organization
  account_name      = var.snowflake_account_name
  user              = var.snowflake_admin_user
  role              = "ACCOUNTADMIN"
  authenticator     = "SNOWFLAKE_JWT"
  private_key       = var.snowflake_private_key_pem
}

resource "snowflake_account_role" "flight_role" {
  name    = "FLIGHT_TRACKER_ROLE"
  comment = "Least-privilege ELT role for Flight Tracker Lakehouse"
}

resource "snowflake_resource_monitor" "flight_monitor" {
  name                 = "FLIGHT_TRACKER_MONITOR"
  credit_quota         = var.monthly_credit_quota
  frequency            = "MONTHLY"
  start_timestamp      = "IMMEDIATELY"
  notify_triggers      = [75]
  suspend_triggers     = [95]
  suspend_immediate_triggers = [100]
}

resource "snowflake_warehouse" "flight_wh" {
  name                      = "FLIGHT_WH"
  warehouse_size            = "XSMALL"
  auto_suspend              = 60
  auto_resume               = true
  initially_suspended       = true
  resource_monitor          = snowflake_resource_monitor.flight_monitor.name
  comment                   = "FinOps XSMALL compute warehouse for Flight Tracker"
}

resource "snowflake_database" "flight_db" {
  name    = "FLIGHT_TRACKER_DB"
  comment = "Geospatial Aviation Lakehouse Database"
}

resource "snowflake_schema" "raw" {
  database = snowflake_database.flight_db.name
  name     = "RAW"
}

resource "snowflake_schema" "transformed" {
  database = snowflake_database.flight_db.name
  name     = "TRANSFORMED"
}

resource "snowflake_schema" "snapshots" {
  database = snowflake_database.flight_db.name
  name     = "SNAPSHOTS"
}

resource "snowflake_schema" "governance" {
  database = snowflake_database.flight_db.name
  name     = "GOVERNANCE"
}

resource "snowflake_tag" "data_domain" {
  database       = snowflake_database.flight_db.name
  schema         = snowflake_schema.governance.name
  name           = "DATA_DOMAIN"
  allowed_values = ["AVIATION_TELEMETRY", "WEATHER_HAZARD", "REFERENCE_MASTER", "ML_INFERENCE", "OBSERVABILITY"]
}

resource "snowflake_tag" "data_tier" {
  database       = snowflake_database.flight_db.name
  schema         = snowflake_schema.governance.name
  name           = "DATA_TIER"
  allowed_values = ["BRONZE", "SILVER", "GOLD"]
}
