output "public_fqdn" {
  description = "Public hostname of relay-api. Point carrier webhooks, media streams and operators here."
  value       = azurerm_container_app.api.ingress[0].fqdn
}

output "public_base_url" {
  description = "Value of RELAY_HTTP__PUBLIC_BASE_URL given to the apps."
  value       = local.public_base_url
}

output "key_vault_uri" {
  description = "URI of the Key Vault holding every secret the apps use."
  value       = azurerm_key_vault.main.vault_uri
}

output "postgres_fqdn" {
  description = "Private hostname of the PostgreSQL server (resolvable inside the virtual network only)."
  value       = azurerm_postgresql_flexible_server.main.fqdn
}

output "resource_group_name" {
  description = "Resource group holding the deployment."
  value       = azurerm_resource_group.main.name
}

output "migrate_job_name" {
  description = "Container Apps job that runs `relay migrate`; start it before releases that change the schema."
  value       = azurerm_container_app_job.migrate.name
}

output "managed_identity_client_id" {
  description = "Client id of the user-assigned identity the apps use for Key Vault and registry access."
  value       = azurerm_user_assigned_identity.app.client_id
}
