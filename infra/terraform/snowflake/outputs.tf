output "database_name" {
  value = snowflake_database.flight_db.name
}

output "warehouse_name" {
  value = snowflake_warehouse.flight_wh.name
}

output "resource_monitor_name" {
  value = snowflake_resource_monitor.flight_monitor.name
}

output "role_name" {
  value = snowflake_account_role.flight_role.name
}
