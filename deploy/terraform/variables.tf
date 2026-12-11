# ---- Placement and naming ---------------------------------------------------------------

variable "subscription_id" {
  description = "Azure subscription that receives the deployment."
  type        = string
}

variable "location" {
  description = "Azure region for every resource, for example westeurope."
  type        = string
}

variable "name_prefix" {
  description = "Short prefix for resource names."
  type        = string
  default     = "relay"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,11}$", var.name_prefix))
    error_message = "name_prefix must be 2-12 characters: lower-case letters, digits and hyphens, starting with a letter."
  }
}

variable "environment" {
  description = "Environment label used in names and tags, for example staging or prod."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9]{1,9}$", var.environment))
    error_message = "environment must be 2-10 lower-case letters or digits, starting with a letter."
  }
}

variable "tags" {
  description = "Extra tags applied to every resource."
  type        = map(string)
  default     = {}
}

# ---- Network ---------------------------------------------------------------------------

variable "vnet_address_space" {
  description = "Address space of the virtual network that hosts the Container Apps environment and PostgreSQL."
  type        = list(string)
  default     = ["10.40.0.0/16"]
}

variable "containerapps_subnet_cidr" {
  description = "Subnet delegated to the Container Apps environment (at least /27 for workload profiles; /23 leaves room to scale)."
  type        = string
  default     = "10.40.0.0/23"
}

variable "postgres_subnet_cidr" {
  description = "Subnet delegated to PostgreSQL Flexible Server."
  type        = string
  default     = "10.40.2.0/24"
}

variable "zone_redundancy_enabled" {
  description = "Spread Container Apps replicas across availability zones. Set false in regions without availability zones."
  type        = bool
  default     = true
}

# ---- Image ----------------------------------------------------------------------------

variable "container_image" {
  description = "Fully qualified image reference for the relay image, for example registry.example.com/relay:1.0.0."
  type        = string
}

variable "container_registry_server" {
  description = "Registry host the image is pulled from (managed identity authentication). Null when the image is public."
  type        = string
  default     = null
}

variable "container_registry_id" {
  description = "Resource id of an Azure Container Registry. When set, the managed identity is granted AcrPull on it."
  type        = string
  default     = null
}

# ---- relay-api ------------------------------------------------------------------------

variable "api_cpu" {
  description = "vCPU per relay-api replica."
  type        = number
  default     = 1
}

variable "api_memory" {
  description = "Memory per relay-api replica, for example 2Gi."
  type        = string
  default     = "2Gi"
}

variable "api_min_replicas" {
  description = "Minimum relay-api replicas. At least 2 so that one replica can be replaced without dropping every live call."
  type        = number
  default     = 2

  validation {
    condition     = var.api_min_replicas >= 2
    error_message = "api_min_replicas must be at least 2."
  }
}

variable "api_max_replicas" {
  description = "Maximum relay-api replicas."
  type        = number
  default     = 10
}

variable "api_http_concurrent_requests" {
  description = "Concurrent HTTP requests per replica that trigger a scale-out."
  type        = number
  default     = 100
}

variable "api_cpu_utilization_percent" {
  description = "Average CPU utilisation that triggers a scale-out. Live calls are CPU-bound on the event loop, so this is the primary signal."
  type        = number
  default     = 60
}

variable "max_concurrent_calls" {
  description = "Calls one relay-api replica accepts before refusing new ones (RELAY_VOICE__MAX_CONCURRENT_CALLS)."
  type        = number
  default     = 50
}

variable "termination_grace_period_seconds" {
  description = "Time a replica receives to finish active calls after it is told to stop. The application drain timeout is derived from it."
  type        = number
  default     = 600

  validation {
    condition     = var.termination_grace_period_seconds >= 90
    error_message = "termination_grace_period_seconds must be at least 90 so the drain timeout stays positive."
  }
}

variable "public_base_url" {
  description = "https origin carriers use to reach the API when a custom domain fronts it. Null uses the generated Container Apps hostname."
  type        = string
  default     = null
}

# ---- relay-worker --------------------------------------------------------------------

variable "worker_cpu" {
  description = "vCPU per relay-worker replica."
  type        = number
  default     = 0.5
}

variable "worker_memory" {
  description = "Memory per relay-worker replica."
  type        = string
  default     = "1Gi"
}

variable "worker_min_replicas" {
  description = "Minimum relay-worker replicas."
  type        = number
  default     = 1

  validation {
    condition     = var.worker_min_replicas >= 1
    error_message = "worker_min_replicas must be at least 1; the worker runs background loops and must never scale to zero."
  }
}

variable "worker_max_replicas" {
  description = "Maximum relay-worker replicas."
  type        = number
  default     = 3
}

# ---- PostgreSQL -----------------------------------------------------------------------

variable "postgres_version" {
  description = "PostgreSQL major version."
  type        = string
  default     = "17"
}

variable "postgres_sku_name" {
  description = "Flexible Server SKU, for example GP_Standard_D2ds_v5."
  type        = string
  default     = "GP_Standard_D2ds_v5"
}

variable "postgres_storage_mb" {
  description = "Allocated storage in MB."
  type        = number
  default     = 65536
}

variable "postgres_backup_retention_days" {
  description = "Point-in-time restore window."
  type        = number
  default     = 14
}

variable "postgres_geo_redundant_backup" {
  description = "Replicate backups to the paired region. Cannot be changed after creation."
  type        = bool
  default     = false
}

variable "postgres_high_availability_mode" {
  description = "ZoneRedundant, SameZone, or null for no standby."
  type        = string
  default     = null

  validation {
    condition     = var.postgres_high_availability_mode == null || contains(["ZoneRedundant", "SameZone"], coalesce(var.postgres_high_availability_mode, "none"))
    error_message = "postgres_high_availability_mode must be ZoneRedundant, SameZone or null."
  }
}

variable "postgres_admin_login" {
  description = "Administrator role name. Owns the schema; used only by the migrate job."
  type        = string
  default     = "relayadmin"
}

variable "postgres_runtime_role" {
  description = "Login role the API and worker connect as. Created and granted by the migrate job (relay migrate --runtime-role); it owns no table."
  type        = string
  default     = "relay_app"

  validation {
    condition     = can(regex("^[a-z_][a-z0-9_]{0,62}$", var.postgres_runtime_role)) && var.postgres_runtime_role != var.postgres_admin_login
    error_message = "postgres_runtime_role must be a lower-case PostgreSQL identifier different from postgres_admin_login."
  }
}

variable "postgres_password_version" {
  description = "Increase to rotate the generated administrator and runtime passwords (rewrites the database secrets). Run the migrate job afterwards so the runtime role gets its new password."
  type        = number
  default     = 1
}

# ---- Temporal (hosted service; relay does not self-host it) ---------------------------

variable "temporal_address" {
  description = "Temporal frontend address, for example my-namespace.a1b2c.tmprl.cloud:7233."
  type        = string
}

variable "temporal_namespace" {
  description = "Temporal namespace."
  type        = string
}

variable "temporal_task_queue" {
  description = "Task queue the worker polls."
  type        = string
  default     = "relay-maintenance"
}

# ---- Operator sign-in -------------------------------------------------------------------

variable "oidc_issuer" {
  description = "OIDC issuer URL operators sign in at."
  type        = string
}

variable "oidc_audience" {
  description = "Audience the API requires in access tokens."
  type        = string
}

variable "oidc_console_client_id" {
  description = "Public (PKCE) client id used by the operator console."
  type        = string
}

variable "oidc_roles_claim" {
  description = "Dotted path of the roles claim in access tokens."
  type        = string
  default     = "roles"
}

# ---- Observability and extra configuration ---------------------------------------------

variable "log_retention_days" {
  description = "Log Analytics retention."
  type        = number
  default     = 30
}

variable "otlp_endpoint" {
  description = "OpenTelemetry collector endpoint (OTLP/HTTP). Null disables export."
  type        = string
  default     = null
}

variable "extra_env" {
  description = "Additional non-secret RELAY_* settings, for example RELAY_TWILIO__ACCOUNT_SID. Names that look like credentials are rejected; use secrets for those."
  type        = map(string)
  default     = {}

  validation {
    condition     = alltrue([for k in keys(var.extra_env) : can(regex("^RELAY_[A-Z0-9_]+$", k)) && !can(regex("(SECRET|TOKEN|PASSWORD|API_KEY|ROUTING_KEY)", k))])
    error_message = "extra_env keys must be RELAY_* names and must not name credentials (SECRET, TOKEN, PASSWORD, API_KEY, ROUTING_KEY); pass those through the secrets variable."
  }
}

# ---- Secrets ---------------------------------------------------------------------------

variable "secrets" {
  description = <<-EOT
    Credential values keyed by secret name. Each entry becomes a Key Vault secret and is
    surfaced to the apps as a Key Vault reference, never as a literal. Allowed names are the
    keys of local.secret_env_names (see main.tf); anthropic-api-key and temporal-api-key are
    required. Supply this through the environment (TF_VAR_secrets) or an untracked file.
  EOT
  type        = map(string)
  sensitive   = true

  validation {
    condition     = contains(nonsensitive(keys(var.secrets)), "anthropic-api-key") && contains(nonsensitive(keys(var.secrets)), "temporal-api-key")
    error_message = "secrets must include anthropic-api-key and temporal-api-key."
  }

  validation {
    condition     = alltrue([for k in nonsensitive(keys(var.secrets)) : contains(keys(local.secret_env_names), k)])
    error_message = "secrets contains a name that relay does not read; see local.secret_env_names in main.tf for the accepted names."
  }

  validation {
    condition     = nonsensitive(alltrue([for v in var.secrets : length(v) > 0]))
    error_message = "secrets values must not be empty."
  }
}

variable "secrets_version" {
  description = "Increase to push changed values of var.secrets to Key Vault (write-only attributes are not diffed)."
  type        = number
  default     = 1
}

variable "key_vault_purge_protection_enabled" {
  description = "Prevent permanent deletion of the vault and its secrets during the retention window."
  type        = bool
  default     = true
}
