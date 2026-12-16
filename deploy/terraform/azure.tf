resource "azurerm_resource_group" "main" {
  name     = "rg-${var.name}"
  location = var.location
}

resource "azurerm_virtual_network" "main" {
  name                = "vnet-${var.name}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  address_space       = ["10.50.0.0/16"]
}

resource "azurerm_network_security_group" "dbx" {
  name                = "nsg-${var.name}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
}

resource "azurerm_subnet" "dbx" {
  for_each             = { public = "10.50.0.0/22", private = "10.50.4.0/22" }
  name                 = "snet-dbx-${each.key}"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [each.value]
  delegation {
    name = "databricks"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet_network_security_group_association" "dbx" {
  for_each                  = azurerm_subnet.dbx
  subnet_id                 = each.value.id
  network_security_group_id = azurerm_network_security_group.dbx.id
}

# Premium tier: Unity Catalog, column masks, row filters. Secure cluster connectivity (no public IPs).
resource "azurerm_databricks_workspace" "main" {
  name                          = "dbw-${var.name}"
  resource_group_name           = azurerm_resource_group.main.name
  location                      = azurerm_resource_group.main.location
  sku                           = "premium"
  public_network_access_enabled = true
  custom_parameters {
    no_public_ip                                         = true
    virtual_network_id                                   = azurerm_virtual_network.main.id
    public_subnet_name                                   = azurerm_subnet.dbx["public"].name
    private_subnet_name                                  = azurerm_subnet.dbx["private"].name
    public_subnet_network_security_group_association_id  = azurerm_subnet_network_security_group_association.dbx["public"].id
    private_subnet_network_security_group_association_id = azurerm_subnet_network_security_group_association.dbx["private"].id
  }
}

# ADLS Gen2: landing files and the managed storage of the catalog.
resource "azurerm_storage_account" "lake" {
  name                            = substr(replace("st${var.name}", "-", ""), 0, 24)
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "ZRS"
  is_hns_enabled                  = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
}

resource "azurerm_storage_container" "c" {
  for_each           = toset(["landing", "catalog"])
  name               = each.key
  storage_account_id = azurerm_storage_account.lake.id
}

# Unity Catalog reaches storage through this managed identity, never with keys.
resource "azurerm_databricks_access_connector" "uc" {
  name                = "ac-${var.name}"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  identity { type = "SystemAssigned" }
}

resource "azurerm_role_assignment" "uc_storage" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.uc.identity[0].principal_id
}

# Live trip events: Event Hubs with the Kafka endpoint (Spark's Kafka source works unchanged).
resource "azurerm_eventhub_namespace" "events" {
  name                = "evh-${var.name}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "Standard"
  capacity            = 2
}

resource "azurerm_eventhub" "trips" {
  name              = "trip-events"
  namespace_id      = azurerm_eventhub_namespace.events.id
  partition_count   = 8
  message_retention = 3
}
