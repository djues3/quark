terraform {
  required_version = ">= 1.5.0"

  required_providers {
    hcloud = {
      source  = "hetznercloud/hcloud"
      version = "~> 1.49"
    }
  }
}

provider "hcloud" {
  # Defaults to the HCLOUD_TOKEN environment variable when var.hcloud_token is null.
  token = var.hcloud_token
}
