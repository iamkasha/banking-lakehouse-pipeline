terraform {
  required_version = ">= 1.5"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.80"
    }
  }
  backend "azurerm" {
    resource_group_name  = "rg-terraform-state"
    storage_account_name = "tfstatebankingpipeline"
    container_name       = "tfstate"
    key                  = "banking-lakehouse.tfstate"
  }
}

provider "azurerm" {
  features {}
}

locals {
  common_tags = {
    Project     = var.project_name
    Environment = var.environment
    ManagedBy   = "terraform"
  }
}

# ── Resource Group ─────────────────────────────────────────────────────────────
resource "azurerm_resource_group" "main" {
  name     = var.resource_group_name
  location = var.azure_location
  tags     = local.common_tags
}

# ── Azure Key Vault (Secrets Management) ──────────────────────────────────────
resource "azurerm_key_vault" "main" {
  name                = "${var.project_name}-kv-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"
  tags                = local.common_tags

  access_policy {
    tenant_id = data.azurerm_client_config.current.tenant_id
    object_id = data.azurerm_client_config.current.object_id
    secret_permissions = ["Get", "List", "Set", "Delete"]
  }
}

data "azurerm_client_config" "current" {}

# Store secrets in Key Vault
resource "azurerm_key_vault_secret" "sqlserver_password" {
  name         = "sqlserver-admin-password"
  value        = var.sqlserver_admin_password
  key_vault_id = azurerm_key_vault.main.id
}

resource "azurerm_key_vault_secret" "synapse_password" {
  name         = "synapse-admin-password"
  value        = var.synapse_admin_password
  key_vault_id = azurerm_key_vault.main.id
}

# ── Azure Data Lake Storage Gen2 ──────────────────────────────────────────────
resource "azurerm_storage_account" "datalake" {
  name                     = var.adls_account_name
  resource_group_name      = azurerm_resource_group.main.name
  location                 = azurerm_resource_group.main.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true   # Hierarchical Namespace = ADLS Gen2
  tags                     = local.common_tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "bronze" {
  name               = "bronze"
  storage_account_id = azurerm_storage_account.datalake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "silver" {
  name               = "silver"
  storage_account_id = azurerm_storage_account.datalake.id
}

resource "azurerm_storage_data_lake_gen2_filesystem" "gold" {
  name               = "gold"
  storage_account_id = azurerm_storage_account.datalake.id
}

# ── Azure SQL Server (Source) ──────────────────────────────────────────────────
resource "azurerm_mssql_server" "source" {
  name                         = "${var.project_name}-sql-${var.environment}"
  resource_group_name          = azurerm_resource_group.main.name
  location                     = azurerm_resource_group.main.location
  version                      = "12.0"
  administrator_login          = var.sqlserver_admin_user
  administrator_login_password = var.sqlserver_admin_password
  tags                         = local.common_tags
}

resource "azurerm_mssql_database" "banking" {
  name           = "banking"
  server_id      = azurerm_mssql_server.source.id
  sku_name       = "GP_S_Gen5_2"   # Serverless — scales to zero when idle
  tags           = local.common_tags
}

# ── Azure Event Hubs (Kafka-compatible streaming) ─────────────────────────────
resource "azurerm_eventhub_namespace" "main" {
  name                = "${var.event_hub_namespace}-${var.environment}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  capacity            = 2
  # kafka_enabled removed — Kafka endpoint is always enabled on Standard tier in azurerm 3.x
  tags                = local.common_tags
}

# One Event Hub per CDC topic
resource "azurerm_eventhub" "transactions" {
  name                = "banking.dbo.transactions"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 4
  message_retention   = 7
}

resource "azurerm_eventhub" "accounts" {
  name                = "banking.dbo.accounts"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 2
  message_retention   = 7
}

resource "azurerm_eventhub" "customers" {
  name                = "banking.dbo.customers"
  namespace_name      = azurerm_eventhub_namespace.main.name
  resource_group_name = azurerm_resource_group.main.name
  partition_count     = 2
  message_retention   = 7
}

# ── Azure Synapse Analytics (Warehouse) ───────────────────────────────────────
resource "azurerm_synapse_workspace" "main" {
  name                                 = "${var.project_name}-synapse-${var.environment}"
  resource_group_name                  = azurerm_resource_group.main.name
  location                             = azurerm_resource_group.main.location
  storage_data_lake_gen2_filesystem_id = azurerm_storage_data_lake_gen2_filesystem.gold.id
  sql_administrator_login              = var.synapse_admin_user
  sql_administrator_login_password     = var.synapse_admin_password
  tags                                 = local.common_tags
}

resource "azurerm_synapse_sql_pool" "main" {
  name                 = "bankingdw"
  synapse_workspace_id = azurerm_synapse_workspace.main.id
  sku_name             = "DW100c"
  create_mode          = "Default"
  tags                 = local.common_tags
}

# ── Azure Schema Registry ─────────────────────────────────────────────────────
resource "azurerm_eventhub_namespace_schema_group" "main" {
  name                  = "banking-schema-group"
  namespace_id          = azurerm_eventhub_namespace.main.id
  schema_compatibility  = "Forward"
  schema_type           = "Avro"
}
