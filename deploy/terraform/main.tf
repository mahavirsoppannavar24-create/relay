data "azurerm_client_config" "current" {}

# Key Vault and PostgreSQL names are globally unique; a stable random suffix avoids clashes
# without baking an organisation name into the configuration.
resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  base   = "${var.name_prefix}-${var.environment}"
  suffix = random_string.suffix.result

  tags = merge(var.tags, {
    application = "relay"
    environment = var.environment
    managed-by  = "terraform"
  })

  # Secret name -> environment variable read by the application (see relay.config.settings).
  # Names double as Key Vault secret names (letters, digits and hyphens only).
  secret_env_names = {
    "anthropic-api-key" = "RELAY_ANTHROPIC__API_KEY"
    "temporal-api-key"  = "RELAY_TEMPORAL__API_KEY"
    "twilio-auth-token" = "RELAY_TWILIO__AUTH_TOKEN"
    # JSON object of key id -> signing key, as RELAY_TWILIO__SHARED_SIGNING_KEYS expects.
    "twilio-shared-signing-keys" = "RELAY_TWILIO__SHARED_SIGNING_KEYS"
    "telnyx-api-key"             = "RELAY_TELNYX__API_KEY"
    "deepgram-api-key"           = "RELAY_DEEPGRAM__API_KEY"
    "assemblyai-api-key"         = "RELAY_ASSEMBLYAI__API_KEY"
    "elevenlabs-api-key"         = "RELAY_ELEVENLABS__API_KEY"
    "cartesia-api-key"           = "RELAY_CARTESIA__API_KEY"
    "buildium-client-secret"     = "RELAY_BUILDIUM__CLIENT_SECRET"
    "sendgrid-api-key"           = "RELAY_SENDGRID__API_KEY"
    "sendgrid-inbound-token"     = "RELAY_SENDGRID__INBOUND_TOKEN"
    "paging-webhook-secret"      = "RELAY_PAGING__WEBHOOK_SECRET"
    "pagerduty-routing-key"      = "RELAY_PAGING__PAGERDUTY_ROUTING_KEY"
  }

  # Database credentials are produced by this configuration, not supplied by an operator.
  # The apps get the runtime role's URL; only the migrate job gets the administrator's.
  database_secret_name                  = "database-url"
  database_admin_secret_name            = "database-admin-url"
  database_runtime_password_secret_name = "database-runtime-password"
  all_secret_env                        = merge(local.secret_env_names, { (local.database_secret_name) = "RELAY_DATABASE__URL" })

  api_name    = "${local.base}-api"
  worker_name = "${local.base}-worker"
  migrate_job = "${local.base}-migrate"

  # For an external environment the app hostname is <app>.<environment default domain>; it is
  # computed here because an app cannot reference its own FQDN in its own environment.
  generated_origin = "https://${local.api_name}.${azurerm_container_app_environment.main.default_domain}"
  public_base_url  = trimsuffix(coalesce(var.public_base_url, local.generated_origin), "/")

  drain_timeout_s = var.termination_grace_period_seconds - 60
}

resource "azurerm_resource_group" "main" {
  name     = "${local.base}-rg"
  location = var.location
  tags     = local.tags
}

# ---- Observability --------------------------------------------------------------------

resource "azurerm_log_analytics_workspace" "main" {
  name                = "${local.base}-logs"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  sku                 = "PerGB2018"
  retention_in_days   = var.log_retention_days
  tags                = local.tags
}

# ---- Network --------------------------------------------------------------------------

resource "azurerm_virtual_network" "main" {
  name                = "${local.base}-vnet"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  address_space       = var.vnet_address_space
  tags                = local.tags
}

resource "azurerm_subnet" "containerapps" {
  name                 = "containerapps"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [var.containerapps_subnet_cidr]

  delegation {
    name = "container-apps-environment"

    service_delegation {
      name    = "Microsoft.App/environments"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }
}

resource "azurerm_subnet" "postgres" {
  name                 = "postgres"
  resource_group_name  = azurerm_resource_group.main.name
  virtual_network_name = azurerm_virtual_network.main.name
  address_prefixes     = [var.postgres_subnet_cidr]

  delegation {
    name = "postgres-flexible-server"

    service_delegation {
      name    = "Microsoft.DBforPostgreSQL/flexibleServers"
      actions = ["Microsoft.Network/virtualNetworks/subnets/join/action"]
    }
  }
}

# ---- Identity and secrets -----------------------------------------------------------------

resource "azurerm_user_assigned_identity" "app" {
  name                = "${local.base}-identity"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_key_vault" "main" {
  name                = "kv-${var.name_prefix}-${var.environment}-${local.suffix}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  tenant_id           = data.azurerm_client_config.current.tenant_id
  sku_name            = "standard"

  # Access is granted by Azure RBAC role assignments only; there are no access policies.
  rbac_authorization_enabled = true
  purge_protection_enabled   = var.key_vault_purge_protection_enabled
  soft_delete_retention_days = 30
  tags                       = local.tags
}

# The principal that runs Terraform writes the secrets.
resource "azurerm_role_assignment" "deployer_secrets_officer" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# The apps read them, and only read.
resource "azurerm_role_assignment" "app_secrets_user" {
  scope                = azurerm_key_vault.main.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_user_assigned_identity.app.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_role_assignment" "app_acr_pull" {
  count = var.container_registry_id == null ? 0 : 1

  scope                = var.container_registry_id
  role_definition_name = "AcrPull"
  principal_id         = azurerm_user_assigned_identity.app.principal_id
  principal_type       = "ServicePrincipal"
}

# Write-only attributes: the value is sent to Key Vault but never stored in Terraform state.
# Change var.secrets_version to push new values.
resource "azurerm_key_vault_secret" "provided" {
  for_each = toset(nonsensitive(keys(var.secrets)))

  name             = each.key
  key_vault_id     = azurerm_key_vault.main.id
  value_wo         = var.secrets[each.key]
  value_wo_version = var.secrets_version
  content_type     = "text/plain"
  tags             = local.tags

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}
