resource "hcloud_firewall" "quark" {
  name   = "${var.cluster_name}-fw"
  labels = local.common_labels

  rule {
    description = "SSH access"
    direction   = "in"
    protocol    = "tcp"
    port        = "22"
    source_ips  = var.ssh_allowed_cidrs
  }

  # Public ports 50000 (coordinator), 50051 (worker), and 4317 (OTLP) are intentionally
  # closed. Hetzner Cloud firewalls apply only to public interfaces; all cluster gRPC
  # and OTLP traffic flows exclusively over the dedicated private network.
}
