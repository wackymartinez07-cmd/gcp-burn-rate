terraform {
  required_version = "= 1.13.11"
  required_providers {
    google = {
      source  = "registry.opentofu.org/hashicorp/google"
      version = "= 7.36.0"
    }
  }
}

variable "run_id" {
  type = string
  validation {
    condition     = can(regex("^[a-f0-9]{16}$", var.run_id))
    error_message = "Expected a 16-character lowercase hexadecimal run ID."
  }
}

locals {
  name = "gbr${var.run_id}"
}

provider "google" {
  # A non-default universe skips the provider's public OpenID userinfo probe.
  universe_domain                  = "localhost"
  project                          = "sre-local"
  region                           = "us-central1"
  user_project_override            = false
  storage_custom_endpoint          = "http://127.0.0.1:4588/storage/v1/"
  kms_custom_endpoint              = "http://127.0.0.1:4588/v1/"
  pubsub_custom_endpoint           = "http://127.0.0.1:4588/v1/"
  monitoring_custom_endpoint       = "http://127.0.0.1:4588/"
  logging_custom_endpoint          = "http://127.0.0.1:4588/v2/"
  service_usage_custom_endpoint    = "http://127.0.0.1:4588/v1/"
  resource_manager_custom_endpoint = "http://127.0.0.1:4588/v1/"
  cloud_billing_custom_endpoint    = "http://127.0.0.1:4588/v1/"
}
