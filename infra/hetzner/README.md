# Quark on Hetzner Cloud

Terraform/OpenTofu configuration and deployment script for a 6-node Quark cluster on Hetzner Cloud (`hel1`, `eu-central`):

- **1 coordinator** (`cpx22`, private IP `10.42.1.10:50000`)
- **4 workers** (`cpx32` default or `ccx23` dedicated vCPU, spread placement group, private IPs `10.42.1.21`..`10.42.1.24:50051`)
- **1 client/loader** (`cpx32`, private IP `10.42.1.11`) for staging ClickBench data and running `hits`
- **Dedicated private network** (`10.42.0.0/16`, subnet `10.42.1.0/24`) so it does not overlap existing `10.0.0.0/16` networks and tears down cleanly
- **Optional external Jaeger attachment** at `10.42.1.50` (attaches an existing server to Quark's private network without managing its lifecycle)

All gRPC (`50000`, `50051`) and OTLP (`4317`) traffic stays strictly on the private network; the public firewall allows only TCP `22` (SSH).

## Prerequisites

1. **Terraform** (`>= 1.5`) or **OpenTofu** (`tofu`), plus `jq`, `ssh`, and `rsync` (or `scp`).
2. **Hetzner Cloud API token** (Read & Write):
   ```sh
   export HCLOUD_TOKEN="your-hetzner-api-token"
   ```
3. **SSH key in Hetzner Cloud**: note its name under *Security -> SSH Keys* (or set `ssh_public_key_path` to upload a local `.pub` key).
4. **glibc compatibility (Ubuntu 24.04 = glibc 2.39)**:
   - If your local build machine has a **newer** glibc than Ubuntu 24.04 (e.g. Arch Linux, Fedora 41+, Debian sid), dynamically linked `cargo build --release` binaries will fail to start on Ubuntu 24.04 with `GLIBC_2.40 not found`.
   - Fix by building a static musl binary:
     ```sh
     rustup target add x86_64-unknown-linux-musl
     # On Arch/Debian/etc., ensure musl-gcc or cargo-zigbuild/cross is installed if needed
     ./deploy.sh --target x86_64-unknown-linux-musl
     ```
   - Alternatively, build on Ubuntu 24.04 (or inside an `ubuntu:24.04` container) and run `./deploy.sh --skip-build`.

## 1. Provision the Cluster

```sh
cd infra/hetzner
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars: set ssh_key_names, tighten ssh_allowed_cidrs, and optionally set jaeger_server_name

terraform init
terraform apply
```

### Dedicated vCPU Benchmarks (`ccx23`)

Override `worker_type` on the command line (or in `terraform.tfvars`):

```sh
terraform apply -var worker_type=ccx23 -var trace_sample_ratio=0.0
```

## 2. Build and Deploy Binaries

```sh
./deploy.sh
```

Useful flags:
- `./deploy.sh --target x86_64-unknown-linux-musl` — cross-compile static musl binaries (recommended if local glibc > 2.39)
- `./deploy.sh --skip-build` — redeploy already-built binaries from `target/[<target>/]release/`
- `./deploy.sh --ssh-key ~/.ssh/id_ed25519` — pass an explicit SSH identity

`deploy.sh` waits for `cloud-init` on all 6 hosts, uploads `quark-coordinator`, `quark-worker`, and `hits` in parallel, restarts the coordinator and waits for `10.42.1.10:50000`, restarts all workers in parallel, and verifies `systemctl is-active` across all 5 service hosts.

## 3. Optional: Jaeger v2 on Your Existing Hetzner Server

When `jaeger_server_name` is set in `terraform.tfvars`, Terraform attaches that server to Quark's private network at `10.42.1.50` and configures `OTEL_EXPORTER_OTLP_ENDPOINT=http://10.42.1.50:4317` on the coordinator and workers.

On the Jaeger server, verify the new private interface has `10.42.1.50` (`ip -4 addr`) and run Jaeger v2 bound **only** to the private IP for OTLP gRPC (`4317`) and loopback for the UI (`16686`):

```sh
docker run -d --name jaeger \
  --restart unless-stopped \
  -p 10.42.1.50:4317:4317 \
  -p 127.0.0.1:16686:16686 \
  jaegertracing/jaeger:2
```

Open the Jaeger UI locally via an SSH tunnel (also printed in `terraform output ssh_commands`):

```sh
ssh -L 16686:127.0.0.1:16686 root@<jaeger-public-ip>
# Then visit http://127.0.0.1:16686
```

## 4. Stage ClickBench Dataset & Run Benchmarks

SSH into the client node (printed by `deploy.sh` and `terraform output ssh_commands`). `/etc/profile.d/quark.sh` automatically puts `/opt/quark/bin` on `PATH` and exports `QUARK_COORDINATOR=http://10.42.1.10:50000`.

```sh
ssh root@<client-public-ip>
cd /var/lib/quark/datasets
```

Download or copy your headerless ClickBench CSV (e.g. `hits-filtered.csv` or `hits.csv`) into `/var/lib/quark/datasets/`:

```sh
# Example: download and decompress official ClickBench hits.csv.gz (~14 GiB compressed, ~75 GiB uncompressed),
# or scp your pre-filtered hits-filtered.csv to /var/lib/quark/datasets/hits-filtered.csv.
# curl -fL https://datasets.clickhouse.com/hits_compatible/hits.csv.gz | gzip -dc > /var/lib/quark/datasets/hits.csv
```

Upload once to the Quark cluster and run the benchmark suite (see `quark-cli/HITS.md` for `--pruned`, `--queries`, and `--rows`):

```sh
hits upload --dataset /var/lib/quark/datasets/hits-filtered.csv --block-size-mib 32

# Note the uploaded remote path printed by `hits upload` (e.g. /hits/<upload-id>/hits.csv)
hits analyze \
  --input /hits/<upload-id>/hits.csv \
  --warmups 1 \
  --repetitions 3 \
  --output /var/lib/quark/datasets/measurements.jsonl \
  --cleanup
```

### Checking Service Logs

```sh
# Coordinator logs
ssh root@<coordinator-public-ip> journalctl -u quark-coordinator -f

# Worker logs
ssh root@<worker-public-ip> journalctl -u quark-worker -f
```

## 5. Teardown

```sh
cd infra/hetzner
terraform destroy
```

> **Note:** If you set `jaeger_server_name`, `terraform destroy` **only detaches** the existing Jaeger server from Quark's `10.42.0.0/16` private network (removing the `hcloud_server_network.jaeger` attachment). Your existing Jaeger server and your pre-existing `10.0.0.0/16` network are **not** destroyed or modified.
