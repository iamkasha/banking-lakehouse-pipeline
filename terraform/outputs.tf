output "resource_group_name" {
  description = "Azure resource group"
  value       = azurerm_resource_group.main.name
}

output "adls_account_name" {
  description = "ADLS Gen2 storage account name"
  value       = azurerm_storage_account.datalake.name
}

output "adls_primary_endpoint" {
  description = "ADLS Gen2 DFS endpoint"
  value       = azurerm_storage_account.datalake.primary_dfs_endpoint
}

output "sqlserver_fqdn" {
  description = "Azure SQL Server fully qualified domain name"
  value       = azurerm_mssql_server.source.fully_qualified_domain_name
}

output "event_hub_namespace_endpoint" {
  description = "Event Hubs namespace Kafka-compatible endpoint"
  value       = "${azurerm_eventhub_namespace.main.name}.servicebus.windows.net:9093"
}

output "synapse_workspace_name" {
  description = "Synapse workspace name"
  value       = azurerm_synapse_workspace.main.name
}

output "synapse_sql_endpoint" {
  description = "Synapse SQL serverless endpoint"
  value       = azurerm_synapse_workspace.main.connectivity_endpoints["sql"]
}

output "key_vault_uri" {
  description = "Azure Key Vault URI"
  value       = azurerm_key_vault.main.vault_uri
}
