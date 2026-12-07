variable "hcloud_token" {
  description = "Hetzner Cloud API token. Leave null to read from the HCLOUD_TOKEN environment variable."
  type        = string
  default     = null
  sensitive   = true
}

variable "cluster_name" {
  description = "Prefix for all created Hetzner Cloud resource names and cluster labels."
  type        = string
  default     = "quark"
}

variable "location" {
  description = "Hetzner Cloud datacenter location (e.g. hel1, fsn1, nbg1)."
  type        = string
  default     = "hel1"
}

variable "network_zone" {
  description = "Hetzner Cloud private network zone matching the chosen location."
  type        = string
  default     = "eu-central"
}

variable "network_cidr" {
  description = "CIDR block for the dedicated Quark private network. Chosen outside 10.0.0.0/16 to avoid colliding with pre-existing Hetzner networks."
  type        = string
  default     = "10.42.0.0/16"
}

variable "subnet_cidr" {
  description = "Subnet CIDR inside network_cidr for Quark nodes and optional Jaeger attachment."
  type        = string
  default     = "10.42.1.0/24"
}

variable "server_image" {
  description = "OS image for all Quark servers."
  type        = string
  default     = "debian-13"
}

variable "enable_ipv4" {
  description = "Allocate public IPv4 Primary IPs on Quark servers. Disabled by default to stay within Hetzner Primary IP limits and avoid IPv4 charges; nodes use IPv6 publicly and the private IPv4 network internally."
  type        = bool
  default     = false
}

variable "coordinator_type" {
  description = "Hetzner Cloud server type for the coordinator node."
  type        = string
  default     = "cpx22"
}

variable "worker_type" {
  description = "Hetzner Cloud server type for worker nodes (e.g. cpx32 for shared vCPU, ccx23 for dedicated vCPU benchmarks)."
  type        = string
  default     = "cpx32"
}

variable "worker_count" {
  description = "Number of Quark worker nodes (1..=10, bounded by Hetzner spread placement group limits)."
  type        = number
  default     = 4

  validation {
    condition     = var.worker_count >= 1 && var.worker_count <= 10 && floor(var.worker_count) == var.worker_count
    error_message = "worker_count must be an integer between 1 and 10."
  }
}

variable "client_type" {
  description = "Hetzner Cloud server type for the dedicated client/loader node."
  type        = string
  default     = "cpx32"
}

variable "ssh_key_names" {
  description = "Names of existing SSH keys registered in your Hetzner Cloud project."
  type        = list(string)
  default     = []
}

variable "ssh_public_key_path" {
  description = "Optional path to a local SSH public key file (e.g. ~/.ssh/id_ed25519.pub) to upload as a managed Hetzner SSH key."
  type        = string
  default     = ""
}

variable "ssh_allowed_cidrs" {
  description = "CIDR blocks allowed to reach TCP port 22 (SSH) on Quark servers. Tighten this to your own IP (e.g. [\"203.0.113.10/32\"]) before applying."
  type        = list(string)
  default     = ["0.0.0.0/0", "::/0"]
}

variable "jaeger_server_name" {
  description = "Optional name of an existing Hetzner Cloud server running Jaeger. When set, Terraform attaches it to the Quark private network at host 50 (e.g. 10.42.1.50) without managing or destroying the server itself."
  type        = string
  default     = ""
}

variable "dataset_volume_name" {
  description = "Optional name of an existing Hetzner Cloud Volume holding ClickBench datasets. When set, Terraform attaches and automounts it on the client node at /mnt/HC_Volume_<id> (and `terraform destroy` only detaches it without deleting the volume). Detach the volume from any other server before applying."
  type        = string
  default     = ""
}

variable "otlp_endpoint" {
  description = "Optional explicit OTLP gRPC endpoint (e.g. http://10.42.1.50:4317). Overrides the automatic endpoint derived from jaeger_server_name."
  type        = string
  default     = ""
}

variable "trace_sample_ratio" {
  description = "Root span trace sampling probability in [0.0, 1.0] passed via --trace-sample-ratio to coordinator and workers. Use 0.0 to disable trace sampling during pure throughput benchmarks."
  type        = number
  default     = 1.0

  validation {
    condition     = var.trace_sample_ratio >= 0.0 && var.trace_sample_ratio <= 1.0
    error_message = "trace_sample_ratio must be between 0.0 and 1.0 inclusive."
  }
}

variable "default_replication_factor" {
  description = "Default block replication factor passed to quark-coordinator."
  type        = number
  default     = 3

  validation {
    condition     = var.default_replication_factor >= 1 && floor(var.default_replication_factor) == var.default_replication_factor
    error_message = "default_replication_factor must be a positive integer."
  }
}

variable "worker_compute_threads" {
  description = "Optional override for quark-worker --compute-threads. Leave 0 to use Quark's default (one thread per available core)."
  type        = number
  default     = 0

  validation {
    condition     = var.worker_compute_threads >= 0 && floor(var.worker_compute_threads) == var.worker_compute_threads
    error_message = "worker_compute_threads must be a non-negative integer."
  }
}

variable "rust_log" {
  description = "RUST_LOG filter written to /etc/quark/coordinator.env and /etc/quark/worker.env."
  type        = string
  default     = "info"
}
