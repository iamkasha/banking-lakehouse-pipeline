variable "azure_location" {
  description = "Azure region"
  type        = string
  default     = "East US"
}

variable "project_name" {
  description = "Project name prefix for all resources"
  type        = string
  default     = "banking-lakehouse"
}

variable "environment" {
  description = "Deployment environment: dev | staging | prod"
  type        = string
  default     = "dev"
}

variable "resource_group_name" {
  description = "Azure resource group name"
  type        = string
  default     = "rg-banking-lakehouse"
}

variable "adls_account_name" {
  description = "Azure Data Lake Storage Gen2 account name (globally unique)"
  type        = string
  default     = "bankinglakehouse"
}

variable "synapse_admin_user" {
  description = "Synapse SQL admin username"
  type        = string
  default     = "sqladmin"
  sensitive   = true
}

variable "synapse_admin_password" {
  description = "Synapse SQL admin password"
  type        = string
  sensitive   = true
}

variable "event_hub_namespace" {
  description = "Azure Event Hubs namespace name"
  type        = string
  default     = "banking-events"
}

variable "sqlserver_admin_user" {
  description = "Azure SQL Server admin username"
  type        = string
  default     = "sqladmin"
  sensitive   = true
}

variable "sqlserver_admin_password" {
  description = "Azure SQL Server admin password"
  type        = string
  sensitive   = true
}
