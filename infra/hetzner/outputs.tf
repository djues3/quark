output "network" {
  description = "Dedicated Quark private network metadata."
  value = {
    id           = hcloud_network.quark.id
    name         = hcloud_network.quark.name
    network_cidr = var.network_cidr
    subnet_cidr  = var.subnet_cidr
  }
}

output "coordinator" {
  description = "Coordinator server endpoints and metadata."
  value = {
    name        = hcloud_server.coordinator.name
    public_ip   = hcloud_server.coordinator.ipv4_address
    private_ip  = local.coordinator_private_ip
    endpoint    = "http://${local.coordinator_private_ip}:50000"
    server_type = hcloud_server.coordinator.server_type
  }
}

output "workers" {
  description = "Worker server endpoints and metadata."
  value = [
    for idx, server in hcloud_server.worker : {
      index       = idx + 1
      name        = server.name
      public_ip   = server.ipv4_address
      private_ip  = local.worker_private_ips[idx]
      endpoint    = "http://${local.worker_private_ips[idx]}:50051"
      server_type = server.server_type
    }
  ]
}

output "client" {
  description = "Client/loader server endpoints and metadata."
  value = {
    name        = hcloud_server.client.name
    public_ip   = hcloud_server.client.ipv4_address
    private_ip  = local.client_private_ip
    server_type = hcloud_server.client.server_type
  }
}

output "jaeger" {
  description = "Attached external Jaeger server details (null when jaeger_server_name is unset)."
  value = var.jaeger_server_name != "" ? {
    server_name   = data.hcloud_server.jaeger[0].name
    public_ip     = data.hcloud_server.jaeger[0].ipv4_address
    private_ip    = local.jaeger_private_ip
    otlp_endpoint = local.effective_otlp_endpoint
  } : null
}

output "effective_otlp_endpoint" {
  description = "Effective OTEL_EXPORTER_OTLP_ENDPOINT configured on coordinator and workers (empty when unset)."
  value       = local.effective_otlp_endpoint
}

output "ssh_commands" {
  description = "Convenience SSH commands for cluster nodes and optional Jaeger UI tunnel."
  value = merge(
    {
      coordinator = "ssh root@${hcloud_server.coordinator.ipv4_address}"
      client      = "ssh root@${hcloud_server.client.ipv4_address}"
    },
    {
      for idx, server in hcloud_server.worker :
      "worker_${idx + 1}" => "ssh root@${server.ipv4_address}"
    },
    var.jaeger_server_name != "" ? {
      jaeger_ui_tunnel = "ssh -L 16686:127.0.0.1:16686 root@${data.hcloud_server.jaeger[0].ipv4_address}"
    } : {}
  )
}
