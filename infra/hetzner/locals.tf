locals {
  common_labels = {
    managed_by = "terraform"
    project    = "quark"
    cluster    = var.cluster_name
  }

  # Deterministic static private IPs inside var.subnet_cidr
  coordinator_private_ip = cidrhost(var.subnet_cidr, 10)
  client_private_ip      = cidrhost(var.subnet_cidr, 11)
  worker_private_ips     = [for i in range(var.worker_count) : cidrhost(var.subnet_cidr, 21 + i)]
  jaeger_private_ip      = cidrhost(var.subnet_cidr, 50)

  effective_otlp_endpoint = (
    var.otlp_endpoint != "" ? var.otlp_endpoint :
    var.jaeger_server_name != "" ? "http://${local.jaeger_private_ip}:4317" :
    ""
  )

  ssh_key_ids = concat(
    [for k in data.hcloud_ssh_key.existing : k.id],
    var.ssh_public_key_path != "" ? [hcloud_ssh_key.local[0].id] : []
  )
}
