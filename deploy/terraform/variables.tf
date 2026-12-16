variable "name" {
  type    = string
  default = "taxi-lakehouse"
}

variable "location" {
  type    = string
  default = "eastus2"
}

variable "metastore_id" {
  type        = string
  description = "Existing Unity Catalog metastore for the region (one per region per account)."
}

variable "groups" {
  type = object({ platform = string, engineers = string, analysts = string, ml = string })
  default = {
    platform  = "data_platform"
    engineers = "data_engineers"
    analysts  = "analysts"
    ml        = "ml_engineers"
  }
}
