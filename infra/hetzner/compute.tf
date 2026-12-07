data "hcloud_ssh_key" "existing" {
  for_each = toset(var.ssh_key_names)
  name     = each.value
}

resource "hcloud_ssh_key" "local" {
  count      = var.ssh_public_key_path != "" ? 1 : 0
  name       = "${var.cluster_name}-ssh-key"
  public_key = trimspace(file(pathexpand(var.ssh_public_key_path)))
  labels     = local.common_labels
}

resource "hcloud_placement_group" "workers" {
  name   = "${var.cluster_name}-workers-spread"
  type   = "spread"
  labels = merge(local.common_labels, { role = "worker" })
}

resource "hcloud_server" "coordinator" {
  name         = "${var.cluster_name}-coordinator"
  server_type  = var.coordinator_type
  image        = var.server_image
  location     = var.location
  ssh_keys     = local.ssh_key_ids
  firewall_ids = [hcloud_firewall.quark.id]
  labels       = merge(local.common_labels, { role = "coordinator" })

  public_net {
    ipv4_enabled = var.enable_ipv4
    ipv6_enabled = true
  }

  network {
    network_id = hcloud_network.quark.id
    ip         = local.coordinator_private_ip
  }

  user_data = templatefile("${path.module}/templates/coordinator.cloud-init.yaml.tftpl", {
    coordinator_private_ip     = local.coordinator_private_ip
    default_replication_factor = var.default_replication_factor
    trace_sample_ratio         = var.trace_sample_ratio
    rust_log                   = var.rust_log
    otlp_endpoint              = local.effective_otlp_endpoint
  })

  depends_on = [hcloud_network_subnet.quark]

  lifecycle {
    precondition {
      condition     = length(local.ssh_key_ids) > 0
      error_message = "Configure at least one SSH key via ssh_key_names or ssh_public_key_path."
    }
  }
}

resource "hcloud_server" "worker" {
  count              = var.worker_count
  name               = "${var.cluster_name}-worker-${count.index + 1}"
  server_type        = var.worker_type
  image              = var.server_image
  location           = var.location
  placement_group_id = hcloud_placement_group.workers.id
  ssh_keys           = local.ssh_key_ids
  firewall_ids       = [hcloud_firewall.quark.id]
  labels             = merge(local.common_labels, { role = "worker", worker_index = tostring(count.index + 1) })

  public_net {
    ipv4_enabled = var.enable_ipv4
    ipv6_enabled = true
  }

  network {
    network_id = hcloud_network.quark.id
    ip         = local.worker_private_ips[count.index]
  }

  user_data = templatefile("${path.module}/templates/worker.cloud-init.yaml.tftpl", {
    worker_index           = count.index + 1
    worker_private_ip      = local.worker_private_ips[count.index]
    coordinator_private_ip = local.coordinator_private_ip
    trace_sample_ratio     = var.trace_sample_ratio
    compute_threads        = var.worker_compute_threads
    rust_log               = var.rust_log
    otlp_endpoint          = local.effective_otlp_endpoint
  })

  depends_on = [hcloud_network_subnet.quark]
}

resource "hcloud_server" "client" {
  name         = "${var.cluster_name}-client"
  server_type  = var.client_type
  image        = var.server_image
  location     = var.location
  ssh_keys     = local.ssh_key_ids
  firewall_ids = [hcloud_firewall.quark.id]
  labels       = merge(local.common_labels, { role = "client" })

  public_net {
    ipv4_enabled = var.enable_ipv4
    ipv6_enabled = true
  }

  network {
    network_id = hcloud_network.quark.id
    ip         = local.client_private_ip
  }

  user_data = templatefile("${path.module}/templates/client.cloud-init.yaml.tftpl", {
    coordinator_private_ip = local.coordinator_private_ip
  })

  depends_on = [hcloud_network_subnet.quark]
}

# Optionally attach an existing persistent Hetzner Volume (e.g. pre-staged ClickBench CSV)
# to the client node. `terraform destroy` only detaches the volume; its data is preserved.
data "hcloud_volume" "dataset" {
  count = var.dataset_volume_name != "" ? 1 : 0
  name  = var.dataset_volume_name
}

resource "hcloud_volume_attachment" "dataset" {
  count     = var.dataset_volume_name != "" ? 1 : 0
  volume_id = data.hcloud_volume.dataset[0].id
  server_id = hcloud_server.client.id
  automount = true
}
