# Tell Terraform we are using Azure
terraform {
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }
  }
}

provider "azurerm" {
  features {}
  subscription_id = "c3b409f1-53c9-4984-a0ab-56da33521d03"
}

# A resource group: the "folder" for the whole project
resource "azurerm_resource_group" "main" {
  name     = "rg-jobtohired"
  location = "northeurope"
}

# A storage account with Data Lake features turned on
resource "azurerm_storage_account" "lake" {
  name                            = "jobtohiredlake26"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true
  allow_nested_items_to_be_public = false
}

# The three pipeline layers
resource "azurerm_storage_container" "bronze" {
  name                  = "bronze"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "silver" {
  name                  = "silver"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

resource "azurerm_storage_container" "gold" {
  name                  = "gold"
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# Who am I? (reads your Azure login details)
data "azurerm_client_config" "current" {}

# The safe for secrets
resource "azurerm_key_vault" "kv" {
  name                       = "kv-jobtohired26"
  location                   = azurerm_resource_group.main.location
  resource_group_name        = azurerm_resource_group.main.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  rbac_authorization_enabled = true
  soft_delete_retention_days = 7
  purge_protection_enabled   = false
}

# Give YOU permission to add and read secrets in the vault
resource "azurerm_role_assignment" "kv_me" {
  scope                = azurerm_key_vault.kv.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# Let ME read and write data in the lake (needed to test the script locally)
resource "azurerm_role_assignment" "lake_me" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

# ---------- Azure Function for ingestion ----------

# Storage used by the Function itself (code package + internal state)
resource "azurerm_storage_account" "func" {
  name                            = "stjthfunc26"
  resource_group_name             = azurerm_resource_group.main.name
  location                        = azurerm_resource_group.main.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  allow_nested_items_to_be_public = false
}

resource "azurerm_storage_container" "deploy" {
  name                  = "deployments"
  storage_account_id    = azurerm_storage_account.func.id
  container_access_type = "private"
}

# Serverless Flex Consumption plan
resource "azurerm_service_plan" "func" {
  name                = "asp-jobtohired"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  os_type             = "Linux"
  sku_name            = "FC1"
}

# The Function App, with its own managed identity
resource "azurerm_function_app_flex_consumption" "ingest" {
  name                = "func-jobtohired-ingest26"
  resource_group_name = azurerm_resource_group.main.name
  location            = azurerm_resource_group.main.location
  service_plan_id     = azurerm_service_plan.func.id
  https_only          = true

  storage_container_type      = "blobContainer"
  storage_container_endpoint  = "${azurerm_storage_account.func.primary_blob_endpoint}${azurerm_storage_container.deploy.name}"
  storage_authentication_type = "StorageAccountConnectionString"
  storage_access_key          = azurerm_storage_account.func.primary_access_key

  runtime_name           = "python"
  runtime_version        = "3.12"
  maximum_instance_count = 40
  instance_memory_in_mb  = 2048

  identity {
    type = "SystemAssigned"
  }

  site_config {}

  app_settings = {
    KEY_VAULT_URL       = azurerm_key_vault.kv.vault_uri
    STORAGE_ACCOUNT_URL = azurerm_storage_account.lake.primary_blob_endpoint
  }
}

# Let the Function READ secrets (not change them)
resource "azurerm_role_assignment" "func_kv" {
  scope                = azurerm_key_vault.kv.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_function_app_flex_consumption.ingest.identity[0].principal_id
}

# Let the Function write raw files into the lake
resource "azurerm_role_assignment" "func_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_function_app_flex_consumption.ingest.identity[0].principal_id
}

resource "azurerm_user_assigned_identity" "github" {
  name                = "id-jobtohired-github"
  resource_group_name = "rg-jobtohired"
  location            = "northeurope"
}

resource "azurerm_federated_identity_credential" "github_main" {
  name                = "github-main-branch"
  user_assigned_identity_id = azurerm_user_assigned_identity.github.id
  audience            = ["api://AzureADTokenExchange"]
  issuer              = "https://token.actions.githubusercontent.com"
  subject             = "repo:Shrovin@179156969/jobtohired@1469938238:ref:refs/heads/main"
}

resource "azurerm_role_assignment" "github_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.github.principal_id
}

output "github_client_id" {
  value = azurerm_user_assigned_identity.github.client_id
}

output "github_tenant_id" {
  value = azurerm_user_assigned_identity.github.tenant_id
}

# ---------- AI layer: Azure OpenAI for theme classification ----------
resource "azurerm_cognitive_account" "openai" {
  name                  = "oai-jobtohired26"
  location              = "swedencentral"
  resource_group_name   = "rg-jobtohired"
  kind                  = "OpenAI"
  sku_name              = "S0"
  custom_subdomain_name = "oai-jobtohired26"
  local_auth_enabled    = false # no API keys: sign-in with Entra ID only
}

resource "azurerm_cognitive_deployment" "mini" {
  name                 = "gpt-4.1-mini"
  cognitive_account_id = azurerm_cognitive_account.openai.id

  model {
    format  = "OpenAI"
    name    = "gpt-4.1-mini"
    version = "2025-04-14"
  }

  sku {
    name     = "GlobalStandard"
    capacity = 10 # 10k tokens per minute: plenty for ~50 short answers
  }
}

# You (for running locally) and the GitHub pipeline identity can call the model
resource "azurerm_role_assignment" "openai_me" {
  scope                = azurerm_cognitive_account.openai.id
  role_definition_name = "Cognitive Services OpenAI User"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "openai_github" {
  scope                = azurerm_cognitive_account.openai.id
  role_definition_name = "Cognitive Services OpenAI User"
  principal_id         = azurerm_user_assigned_identity.github.principal_id
}

output "openai_endpoint" {
  value = azurerm_cognitive_account.openai.endpoint
}