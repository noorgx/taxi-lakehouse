terraform {
  required_version = ">= 1.9"
  required_providers {
    azurerm    = { source = "hashicorp/azurerm", version = "~> 4.50" }
    databricks = { source = "databricks/databricks", version = "~> 1.90" }
  }
}

provider "azurerm" {
  features {}
}

# Workspace-level provider: configured from the workspace created below.
provider "databricks" {
  host                        = azurerm_databricks_workspace.main.workspace_url
  azure_workspace_resource_id = azurerm_databricks_workspace.main.id
}
