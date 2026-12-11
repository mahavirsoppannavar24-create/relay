terraform {
  # 1.11 introduced write-only attributes and ephemeral resources, which keep the database
  # password and provider secrets out of the state file.
  required_version = ">= 1.11"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.16"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.9"
    }
  }

  # Partial configuration: supply the storage account details at init time, for example
  #   terraform init -backend-config="resource_group_name=..." -backend-config="storage_account_name=..." \
  #     -backend-config="container_name=tfstate" -backend-config="key=relay.tfstate"
  backend "azurerm" {}
}

provider "azurerm" {
  subscription_id = var.subscription_id

  features {
    key_vault {
      # Secrets are managed by this configuration; destroying the environment must not leave
      # soft-deleted vaults that block re-creation under the same name.
      purge_soft_delete_on_destroy = false
    }
  }
}
