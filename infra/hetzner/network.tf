resource "hcloud_network" "quark" {
  name     = "${var.cluster_name}-net"
  ip_range = var.network_cidr
  labels   = local.common_labels
}

resource "hcloud_network_subnet" "quark" {
  network_id   = hcloud_network.quark.id
  type         = "cloud"
  network_zone = var.network_zone
  ip_range     = var.subnet_cidr
}

# Optionally attach an already-existing Jaeger server to Quark's private network.
# `terraform destroy` only detaches this network attachment; the Jaeger server is untouched.
data "hcloud_server" "jaeger" {
  count = var.jaeger_server_name != "" ? 1 : 0
  name  = var.jaeger_server_name
}

resource "hcloud_server_network" "jaeger" {
  count      = var.jaeger_server_name != "" ? 1 : 0
  server_id  = data.hcloud_server.jaeger[0].id
  network_id = hcloud_network.quark.id
  ip         = local.jaeger_private_ip

  depends_on = [hcloud_network_subnet.quark]
}
