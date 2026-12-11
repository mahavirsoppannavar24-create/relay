resource "azurerm_container_app_environment" "main" {
  name                = "${local.base}-env"
  location            = azurerm_resource_group.main.location
  resource_group_name = azurerm_resource_group.main.name

  log_analytics_workspace_id = azurerm_log_analytics_workspace.main.id
  logs_destination           = "log-analytics"

  infrastructure_subnet_id       = azurerm_subnet.containerapps.id
  internal_load_balancer_enabled = false
  zone_redundancy_enabled        = var.zone_redundancy_enabled

  workload_profile {
    name                  = "Consumption"
    workload_profile_type = "Consumption"
  }

  tags = local.tags
}

locals {
  # Key Vault references, resolved by the platform with the managed identity. The apps never
  # hold a literal credential in their definition.
  secret_ids = merge(
    { for name, secret in azurerm_key_vault_secret.provided : name => secret.versionless_id },
    { (local.database_secret_name) = azurerm_key_vault_secret.database_url.versionless_id },
  )

  secret_env = [
    for name, id in local.secret_ids : { name = local.all_secret_env[name], secret_name = name }
  ]

  plain_env = merge(
    {
      RELAY_ENVIRONMENT                 = var.environment
      RELAY_HTTP__HOST                  = "0.0.0.0"
      RELAY_HTTP__PORT                  = "18100"
      RELAY_HTTP__PUBLIC_BASE_URL       = local.public_base_url
      RELAY_HTTP__DRAIN_TIMEOUT_S       = tostring(local.drain_timeout_s)
      RELAY_TEMPORAL__ADDRESS           = var.temporal_address
      RELAY_TEMPORAL__NAMESPACE         = var.temporal_namespace
      RELAY_TEMPORAL__TASK_QUEUE        = var.temporal_task_queue
      RELAY_TEMPORAL__TLS               = "true"
      RELAY_OIDC__ISSUER                = var.oidc_issuer
      RELAY_OIDC__AUDIENCE              = var.oidc_audience
      RELAY_OIDC__ROLES_CLAIM           = var.oidc_roles_claim
      RELAY_OIDC__CONSOLE_CLIENT_ID     = var.oidc_console_client_id
      RELAY_VOICE__MAX_CONCURRENT_CALLS = tostring(var.max_concurrent_calls)
      RELAY_OBSERVABILITY__LOG_LEVEL    = "INFO"
    },
    var.otlp_endpoint == null ? {} : { RELAY_OBSERVABILITY__OTLP_ENDPOINT = var.otlp_endpoint },
    var.extra_env,
  )

  registry_server = var.container_registry_server
}

# ---- relay-api: carrier webhooks, media WebSockets, operator API and console ---------------

resource "azurerm_container_app" "api" {
  name                         = local.api_name
  container_app_environment_id = azurerm_container_app_environment.main.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single" # session affinity requires a single active revision
  workload_profile_name        = "Consumption"
  tags                         = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.app.id]
  }

  dynamic "registry" {
    for_each = local.registry_server == null ? [] : [local.registry_server]

    content {
      server   = registry.value
      identity = azurerm_user_assigned_identity.app.id
    }
  }

  dynamic "secret" {
    for_each = local.secret_ids

    content {
      name                = secret.key
      key_vault_secret_id = secret.value
      identity            = azurerm_user_assigned_identity.app.id
    }
  }

  ingress {
    external_enabled = true
    target_port      = 18100

    # auto negotiates HTTP/1.1 or HTTP/2 per connection and carries WebSocket upgrades, which
    # is what carriers use for media streams. Session affinity (ingress sticky sessions,
    # affinity = sticky) pins a client to one replica for as long as that replica lives; the
    # live call state is held in that replica's memory.
    transport                  = "auto"
    session_affinity_enabled   = true
    allow_insecure_connections = false

    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }

  template {
    min_replicas                     = var.api_min_replicas
    max_replicas                     = var.api_max_replicas
    termination_grace_period_seconds = var.termination_grace_period_seconds

    container {
      name   = "relay-api"
      image  = var.container_image
      args   = ["serve"]
      cpu    = var.api_cpu
      memory = var.api_memory

      dynamic "env" {
        for_each = local.plain_env

        content {
          name  = env.key
          value = env.value
        }
      }

      dynamic "env" {
        for_each = local.secret_env

        content {
          name        = env.value.name
          secret_name = env.value.secret_name
        }
      }

      startup_probe {
        transport               = "HTTP"
        port                    = 18100
        path                    = "/healthz"
        interval_seconds        = 5
        timeout                 = 3
        failure_count_threshold = 12
      }

      liveness_probe {
        transport               = "HTTP"
        port                    = 18100
        path                    = "/healthz"
        interval_seconds        = 10
        timeout                 = 3
        failure_count_threshold = 3
      }

      readiness_probe {
        transport               = "HTTP"
        port                    = 18100
        path                    = "/readyz"
        interval_seconds        = 5
        timeout                 = 3
        failure_count_threshold = 3
      }
    }

    # CPU is the primary signal: a live call costs steady event-loop time. The request rule
    # adds headroom for webhook bursts and console traffic.
    custom_scale_rule {
      name             = "cpu"
      custom_rule_type = "cpu"
      metadata = {
        type  = "Utilization"
        value = tostring(var.api_cpu_utilization_percent)
      }
    }

    http_scale_rule {
      name                = "http-concurrency"
      concurrent_requests = tostring(var.api_http_concurrent_requests)
    }
  }

  depends_on = [
    azurerm_role_assignment.app_secrets_user,
    azurerm_role_assignment.app_acr_pull,
  ]
}

# ---- relay-worker: Temporal worker, outbox dispatcher, inbox router (no ingress) ---------

resource "azurerm_container_app" "worker" {
  name                         = local.worker_name
  container_app_environment_id = azurerm_container_app_environment.main.id
  resource_group_name          = azurerm_resource_group.main.name
  revision_mode                = "Single"
  workload_profile_name        = "Consumption"
  tags                         = local.tags

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.app.id]
  }

  dynamic "registry" {
    for_each = local.registry_server == null ? [] : [local.registry_server]

    content {
      server   = registry.value
      identity = azurerm_user_assigned_identity.app.id
    }
  }

  dynamic "secret" {
    for_each = local.secret_ids

    content {
      name                = secret.key
      key_vault_secret_id = secret.value
      identity            = azurerm_user_assigned_identity.app.id
    }
  }

  template {
    min_replicas = var.worker_min_replicas
    max_replicas = var.worker_max_replicas

    container {
      name   = "relay-worker"
      image  = var.container_image
      args   = ["worker"]
      cpu    = var.worker_cpu
      memory = var.worker_memory

      dynamic "env" {
        for_each = local.plain_env

        content {
          name  = env.key
          value = env.value
        }
      }

      dynamic "env" {
        for_each = local.secret_env

        content {
          name        = env.value.name
          secret_name = env.value.secret_name
        }
      }
    }

    custom_scale_rule {
      name             = "cpu"
      custom_rule_type = "cpu"
      metadata = {
        type  = "Utilization"
        value = "70"
      }
    }
  }

  depends_on = [
    azurerm_role_assignment.app_secrets_user,
    azurerm_role_assignment.app_acr_pull,
  ]
}

# ---- Schema migration: run on demand before a release that changes the schema -------------
#   az containerapp job start --name <migrate_job_name> --resource-group <resource_group_name>

resource "azurerm_container_app_job" "migrate" {
  name                         = local.migrate_job
  location                     = azurerm_resource_group.main.location
  resource_group_name          = azurerm_resource_group.main.name
  container_app_environment_id = azurerm_container_app_environment.main.id
  workload_profile_name        = "Consumption"
  replica_timeout_in_seconds   = 900
  replica_retry_limit          = 0
  tags                         = local.tags

  manual_trigger_config {
    parallelism              = 1
    replica_completion_count = 1
  }

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.app.id]
  }

  dynamic "registry" {
    for_each = local.registry_server == null ? [] : [local.registry_server]

    content {
      server   = registry.value
      identity = azurerm_user_assigned_identity.app.id
    }
  }

  # The administrator URL and the runtime role's password exist only in this job.
  secret {
    name                = local.database_admin_secret_name
    key_vault_secret_id = azurerm_key_vault_secret.database_admin_url.versionless_id
    identity            = azurerm_user_assigned_identity.app.id
  }

  secret {
    name                = local.database_runtime_password_secret_name
    key_vault_secret_id = azurerm_key_vault_secret.database_runtime_password.versionless_id
    identity            = azurerm_user_assigned_identity.app.id
  }

  template {
    container {
      name   = "relay-migrate"
      image  = var.container_image
      args   = ["migrate", "--runtime-role", var.postgres_runtime_role]
      cpu    = 0.25
      memory = "0.5Gi"

      env {
        name        = "RELAY_DATABASE__URL"
        secret_name = local.database_admin_secret_name
      }

      env {
        name        = "RELAY_RUNTIME_DB_PASSWORD"
        secret_name = local.database_runtime_password_secret_name
      }
    }
  }

  depends_on = [
    azurerm_role_assignment.app_secrets_user,
    azurerm_role_assignment.app_acr_pull,
  ]
}
