# Private access: the server lives in a delegated subnet and resolves through a private DNS
# zone linked to the virtual network. It has no public endpoint.

resource "azurerm_private_dns_zone" "postgres" {
  name                = "${local.base}.private.postgres.database.azure.com"
  resource_group_name = azurerm_resource_group.main.name
  tags                = local.tags
}

resource "azurerm_private_dns_zone_virtual_network_link" "postgres" {
  name                = "${local.base}-postgres"
  private_dns_zone_id = azurerm_private_dns_zone.postgres.id
  virtual_network_id  = azurerm_virtual_network.main.id
  tags                = local.tags
}

# Ephemeral: generated for this run only and never written to state. It reaches the server
# and Key Vault through write-only attributes; rotate with var.postgres_password_version.
ephemeral "random_password" "postgres" {
  length  = 40
  special = false
}

resource "azurerm_postgresql_flexible_server" "main" {
  name                = "${local.base}-pg-${local.suffix}"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name
  version             = var.postgres_version
  sku_name            = var.postgres_sku_name
  storage_mb          = var.postgres_storage_mb

  administrator_login               = var.postgres_admin_login
  administrator_password_wo         = ephemeral.random_password.postgres.result
  administrator_password_wo_version = var.postgres_password_version

  delegated_subnet_id           = azurerm_subnet.postgres.id
  private_dns_zone_id           = azurerm_private_dns_zone.postgres.id
  public_network_access_enabled = false

  backup_retention_days        = var.postgres_backup_retention_days
  geo_redundant_backup_enabled = var.postgres_geo_redundant_backup
  tags                         = local.tags

  dynamic "high_availability" {
    for_each = var.postgres_high_availability_mode == null ? [] : [var.postgres_high_availability_mode]

    content {
      mode = high_availability.value
    }
  }

  authentication {
    password_auth_enabled = true
  }

  lifecycle {
    # Azure picks and may move the zone after failover.
    ignore_changes = [zone, high_availability[0].standby_availability_zone]
  }

  depends_on = [azurerm_private_dns_zone_virtual_network_link.postgres]
}

resource "azurerm_postgresql_flexible_server_database" "relay" {
  name      = "relay"
  server_id = azurerm_postgresql_flexible_server.main.id
  charset   = "UTF8"
  collation = "en_US.utf8"
}

# Two roles. The administrator owns the schema and is used only by the migrate job. The API
# and worker connect as var.postgres_runtime_role, which `relay migrate --runtime-role`
# creates and grants exactly what the application needs: it owns no table, so it cannot
# disable the append-only triggers, truncate, or rewrite the conversation log, the audit log
# or the decision record.
#
# Ephemeral: generated for this run only and never written to state; it reaches Key Vault
# through write-only attributes. After increasing var.postgres_password_version, run the
# migrate job (it sets the new runtime password) before the apps start a new revision.
ephemeral "random_password" "runtime" {
  length  = 40
  special = false
}

locals {
  # verify-full: TLS with the server certificate checked against the system CA bundle of
  # the runtime image (Debian ca-certificates, which carries the roots Azure Database for
  # PostgreSQL chains to) and the host name checked against it.
  postgres_tls = "sslmode=verify-full&sslrootcert=/etc/ssl/certs/ca-certificates.crt"
}

resource "azurerm_key_vault_secret" "database_url" {
  name             = local.database_secret_name
  key_vault_id     = azurerm_key_vault.main.id
  content_type     = "text/plain"
  value_wo_version = var.postgres_password_version
  tags             = local.tags

  value_wo = format(
    "postgresql://%s:%s@%s:5432/%s?%s",
    var.postgres_runtime_role,
    ephemeral.random_password.runtime.result,
    azurerm_postgresql_flexible_server.main.fqdn,
    azurerm_postgresql_flexible_server_database.relay.name,
    local.postgres_tls,
  )

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}

resource "azurerm_key_vault_secret" "database_admin_url" {
  name             = local.database_admin_secret_name
  key_vault_id     = azurerm_key_vault.main.id
  content_type     = "text/plain"
  value_wo_version = var.postgres_password_version
  tags             = local.tags

  value_wo = format(
    "postgresql://%s:%s@%s:5432/%s?%s",
    var.postgres_admin_login,
    ephemeral.random_password.postgres.result,
    azurerm_postgresql_flexible_server.main.fqdn,
    azurerm_postgresql_flexible_server_database.relay.name,
    local.postgres_tls,
  )

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}

resource "azurerm_key_vault_secret" "database_runtime_password" {
  name             = local.database_runtime_password_secret_name
  key_vault_id     = azurerm_key_vault.main.id
  content_type     = "text/plain"
  value_wo_version = var.postgres_password_version
  value_wo         = ephemeral.random_password.runtime.result
  tags             = local.tags

  depends_on = [azurerm_role_assignment.deployer_secrets_officer]
}
