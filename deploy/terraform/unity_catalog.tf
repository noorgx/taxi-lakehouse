resource "databricks_metastore_assignment" "main" {
  workspace_id = azurerm_databricks_workspace.main.workspace_id
  metastore_id = var.metastore_id
}

resource "databricks_storage_credential" "lake" {
  name = "${var.name}-mi"
  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.uc.id
  }
  depends_on = [databricks_metastore_assignment.main]
}

resource "databricks_external_location" "c" {
  for_each        = azurerm_storage_container.c
  name            = "${var.name}-${each.key}"
  url             = "abfss://${each.key}@${azurerm_storage_account.lake.name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.lake.name
  depends_on      = [azurerm_role_assignment.uc_storage]
}

resource "databricks_catalog" "taxi" {
  name         = "taxi"
  storage_root = databricks_external_location.c["catalog"].url
  comment      = "NYC trips lakehouse"
}

resource "databricks_schema" "s" {
  for_each     = toset(["landing", "bronze", "silver", "gold", "quality", "ml"])
  catalog_name = databricks_catalog.taxi.name
  name         = each.key
}

resource "databricks_volume" "tlc" {
  name             = "tlc"
  catalog_name     = databricks_catalog.taxi.name
  schema_name      = databricks_schema.s["landing"].name
  volume_type      = "EXTERNAL"
  storage_location = databricks_external_location.c["landing"].url
}

locals {
  # Least privilege per group and schema.
  schema_grants = {
    bronze  = { (var.groups.engineers) = ["ALL_PRIVILEGES"] }
    silver  = { (var.groups.engineers) = ["ALL_PRIVILEGES"], (var.groups.ml) = ["USE_SCHEMA", "SELECT"] }
    gold    = { (var.groups.engineers) = ["ALL_PRIVILEGES"], (var.groups.ml) = ["USE_SCHEMA", "SELECT"], (var.groups.analysts) = ["USE_SCHEMA", "SELECT"] }
    quality = { (var.groups.engineers) = ["ALL_PRIVILEGES"], (var.groups.analysts) = ["USE_SCHEMA", "SELECT"] }
    ml      = { (var.groups.ml) = ["ALL_PRIVILEGES"], (var.groups.analysts) = ["USE_SCHEMA", "SELECT"] }
    landing = { (var.groups.engineers) = ["USE_SCHEMA", "READ_VOLUME", "WRITE_VOLUME"] }
  }
}

resource "databricks_grants" "catalog" {
  catalog = databricks_catalog.taxi.name
  dynamic "grant" {
    for_each = [var.groups.engineers, var.groups.analysts, var.groups.ml]
    content {
      principal  = grant.value
      privileges = ["USE_CATALOG"]
    }
  }
  grant {
    principal  = var.groups.platform
    privileges = ["ALL_PRIVILEGES"]
  }
}

resource "databricks_grants" "schema" {
  for_each = local.schema_grants
  schema   = "${databricks_catalog.taxi.name}.${each.key}"
  dynamic "grant" {
    for_each = each.value
    content {
      principal  = grant.key
      privileges = grant.value
    }
  }
  depends_on = [databricks_schema.s]
}

# Jobs run on serverless; interactive clusters are limited by this policy.
resource "databricks_cluster_policy" "engineers" {
  name = "engineers-small"
  definition = jsonencode({
    "autotermination_minutes" : { "type" : "range", "maxValue" : 60, "defaultValue" : 30 },
    "num_workers" : { "type" : "range", "maxValue" : 8 },
    "data_security_mode" : { "type" : "fixed", "value" : "USER_ISOLATION" },
    "spark_version" : { "type" : "unlimited", "defaultValue" : "auto:latest-lts" }
  })
}

output "workspace_url" {
  value = "https://${azurerm_databricks_workspace.main.workspace_url}"
}
