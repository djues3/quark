#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

SKIP_BUILD=false
RUST_TARGET=""
BUILD_JOBS=6
SSH_USER="root"
SSH_KEY=""

usage() {
  cat <<'EOF'
Usage: deploy.sh [OPTIONS]

Build (unless --skip-build) and deploy Quark binaries to the Hetzner cluster
provisioned by Terraform/OpenTofu in infra/hetzner/.

Options:
  --skip-build          Skip `cargo build` and deploy existing release binaries
  --target <triple>     Build/deploy for a specific Rust target (e.g. x86_64-unknown-linux-musl)
  --jobs, -j <n>        Cargo build jobs (default: 6)
  --ssh-user <user>     SSH user on Hetzner nodes (default: root)
  --ssh-key <path>      Optional SSH private key path (-i)
  -h, --help            Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build)
      SKIP_BUILD=true
      shift
      ;;
    --target)
      [[ $# -ge 2 ]] || { echo "Error: --target requires a value" >&2; exit 1; }
      RUST_TARGET="$2"
      shift 2
      ;;
    --jobs|-j)
      [[ $# -ge 2 ]] || { echo "Error: $1 requires a value" >&2; exit 1; }
      BUILD_JOBS="$2"
      shift 2
      ;;
    --ssh-user)
      [[ $# -ge 2 ]] || { echo "Error: --ssh-user requires a value" >&2; exit 1; }
      SSH_USER="$2"
      shift 2
      ;;
    --ssh-key)
      [[ $# -ge 2 ]] || { echo "Error: --ssh-key requires a value" >&2; exit 1; }
      SSH_KEY="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

log() {
  printf '[deploy] %s\n' "$*"
}

die() {
  printf '[deploy] ERROR: %s\n' "$*" >&2
  exit 1
}

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "Required command not found in PATH: $1"
}

if command -v tofu >/dev/null 2>&1; then
  TF_BIN="tofu"
elif command -v terraform >/dev/null 2>&1; then
  TF_BIN="terraform"
else
  die "Neither 'tofu' nor 'terraform' was found in PATH."
fi

require_cmd jq
require_cmd ssh

USE_RSYNC=false
if command -v rsync >/dev/null 2>&1; then
  USE_RSYNC=true
else
  require_cmd scp
fi

if [[ -n "${RUST_TARGET}" ]]; then
  BIN_DIR="${REPO_ROOT}/target/${RUST_TARGET}/release"
else
  BIN_DIR="${REPO_ROOT}/target/release"
fi

if [[ "${SKIP_BUILD}" == false ]]; then
  require_cmd cargo
  log "Building release binaries (jobs=${BUILD_JOBS}${RUST_TARGET:+, target=${RUST_TARGET}})..."
  build_cmd=(
    cargo build --release --locked -j "${BUILD_JOBS}"
    -p quark-coordinator -p quark-worker -p quark-cli
    --bin quark-coordinator --bin quark-worker --bin hits
  )
  if [[ -n "${RUST_TARGET}" ]]; then
    build_cmd+=(--target "${RUST_TARGET}")
  fi
  (cd "${REPO_ROOT}" && "${build_cmd[@]}")
else
  log "Skipping build (--skip-build); using binaries from ${BIN_DIR}"
fi

for bin in quark-coordinator quark-worker hits; do
  [[ -x "${BIN_DIR}/${bin}" ]] || die "Expected executable binary not found: ${BIN_DIR}/${bin}"
done

log "Reading cluster inventory from ${TF_BIN} outputs..."
TF_OUTPUT="$("${TF_BIN}" -chdir="${SCRIPT_DIR}" output -json)" || die "Failed to read ${TF_BIN} outputs. Run '${TF_BIN} apply' first."

COORD_NAME="$(jq -r '.coordinator.value.name' <<<"${TF_OUTPUT}")"
COORD_PUB="$(jq -r '.coordinator.value.public_ip' <<<"${TF_OUTPUT}")"
COORD_PRIV="$(jq -r '.coordinator.value.private_ip' <<<"${TF_OUTPUT}")"

CLIENT_NAME="$(jq -r '.client.value.name' <<<"${TF_OUTPUT}")"
CLIENT_PUB="$(jq -r '.client.value.public_ip' <<<"${TF_OUTPUT}")"
CLIENT_PRIV="$(jq -r '.client.value.private_ip' <<<"${TF_OUTPUT}")"

mapfile -t WORKER_NAMES < <(jq -r '.workers.value[].name' <<<"${TF_OUTPUT}")
mapfile -t WORKER_PUBS < <(jq -r '.workers.value[].public_ip' <<<"${TF_OUTPUT}")
mapfile -t WORKER_PRIVS < <(jq -r '.workers.value[].private_ip' <<<"${TF_OUTPUT}")

[[ -n "${COORD_PUB}" && "${COORD_PUB}" != "null" ]] || die "Coordinator public_ip missing from ${TF_BIN} output."
[[ -n "${CLIENT_PUB}" && "${CLIENT_PUB}" != "null" ]] || die "Client public_ip missing from ${TF_BIN} output."
[[ ${#WORKER_PUBS[@]} -gt 0 ]] || die "No workers found in ${TF_BIN} output."

KNOWN_HOSTS_FILE="${SCRIPT_DIR}/.known_hosts"
if [[ -f "${SCRIPT_DIR}/terraform.tfstate" && "${SCRIPT_DIR}/terraform.tfstate" -nt "${KNOWN_HOSTS_FILE}" ]]; then
  rm -f "${KNOWN_HOSTS_FILE}"
fi
touch "${KNOWN_HOSTS_FILE}"
chmod 0600 "${KNOWN_HOSTS_FILE}"

SSH_OPTS=(
  -o BatchMode=yes
  -o ConnectTimeout=10
  -o StrictHostKeyChecking=accept-new
  -o "UserKnownHostsFile=${KNOWN_HOSTS_FILE}"
)
if [[ -n "${SSH_KEY}" ]]; then
  SSH_OPTS+=(-i "${SSH_KEY}")
fi

ssh_cmd() {
  local host="$1"
  shift
  ssh "${SSH_OPTS[@]}" "${SSH_USER}@${host}" "$@"
}

wait_for_host() {
  local name="$1"
  local host="$2"
  local attempts=0
  local max_attempts=36

  until ssh_cmd "${host}" true >/dev/null 2>&1; do
    attempts=$((attempts + 1))
    if [[ ${attempts} -ge ${max_attempts} ]]; then
      die "Timed out waiting for SSH on ${name} (${host})"
    fi
    sleep 5
  done

  local rc=0
  ssh_cmd "${host}" "cloud-init status --wait >/dev/null" || rc=$?
  if [[ ${rc} -eq 0 ]]; then
    log "Host ready: ${name} (${host})"
  elif [[ ${rc} -eq 2 ]]; then
    log "Host ready (cloud-init reported recoverable warning): ${name} (${host})"
  else
    die "cloud-init failed on ${name} (${host}) with exit code ${rc}"
  fi
}

format_remote_host() {
  local host="$1"
  if [[ "${host}" == *:* ]]; then
    printf '[%s]' "${host}"
  else
    printf '%s' "${host}"
  fi
}

upload_binary() {
  local name="$1"
  local host="$2"
  local local_path="$3"
  local remote_path="$4"
  local remote_host
  remote_host="$(format_remote_host "${host}")"

  if [[ "${USE_RSYNC}" == true ]]; then
    local ssh_rsh="ssh"
    local opt
    for opt in "${SSH_OPTS[@]}"; do
      ssh_rsh+=" $(printf '%q' "${opt}")"
    done
    rsync -az --chmod=F0755 -e "${ssh_rsh}" \
      "${local_path}" "${SSH_USER}@${remote_host}:${remote_path}"
  else
    local tmp_path="${remote_path}.tmp.$$"
    scp "${SSH_OPTS[@]}" "${local_path}" "${SSH_USER}@${remote_host}:${tmp_path}" >/dev/null
    ssh_cmd "${host}" "chmod 0755 '${tmp_path}' && mv -f '${tmp_path}' '${remote_path}'"
  fi
  log "Uploaded $(basename "${local_path}") -> ${name}:${remote_path}"
}

log "Waiting for SSH and cloud-init completion across all $((2 + ${#WORKER_PUBS[@]})) nodes..."
wait_pids=()
wait_for_host "${COORD_NAME}" "${COORD_PUB}" &
wait_pids+=($!)
wait_for_host "${CLIENT_NAME}" "${CLIENT_PUB}" &
wait_pids+=($!)
for i in "${!WORKER_PUBS[@]}"; do
  wait_for_host "${WORKER_NAMES[$i]}" "${WORKER_PUBS[$i]}" &
  wait_pids+=($!)
done

wait_failed=0
for pid in "${wait_pids[@]}"; do
  wait "${pid}" || wait_failed=1
done
[[ ${wait_failed} -eq 0 ]] || die "One or more hosts failed cloud-init readiness checks."

log "Uploading binaries in parallel..."
upload_pids=()
upload_binary "${COORD_NAME}" "${COORD_PUB}" "${BIN_DIR}/quark-coordinator" "/opt/quark/bin/quark-coordinator" &
upload_pids+=($!)
upload_binary "${CLIENT_NAME}" "${CLIENT_PUB}" "${BIN_DIR}/hits" "/opt/quark/bin/hits" &
upload_pids+=($!)
for i in "${!WORKER_PUBS[@]}"; do
  upload_binary "${WORKER_NAMES[$i]}" "${WORKER_PUBS[$i]}" "${BIN_DIR}/quark-worker" "/opt/quark/bin/quark-worker" &
  upload_pids+=($!)
done

upload_failed=0
for pid in "${upload_pids[@]}"; do
  wait "${pid}" || upload_failed=1
done
[[ ${upload_failed} -eq 0 ]] || die "One or more binary uploads failed."

log "Starting quark-coordinator on ${COORD_NAME} (${COORD_PRIV}:50000)..."
ssh_cmd "${COORD_PUB}" "systemctl daemon-reload && systemctl enable quark-coordinator.service && systemctl restart quark-coordinator.service"

log "Waiting for coordinator TCP listener on ${COORD_PRIV}:50000..."
coord_ready=false
for _ in $(seq 1 30); do
  if ssh_cmd "${COORD_PUB}" "bash -c 'exec 3<>/dev/tcp/${COORD_PRIV}/50000' >/dev/null 2>&1"; then
    coord_ready=true
    break
  fi
  sleep 1
done
if [[ "${coord_ready}" != true ]]; then
  ssh_cmd "${COORD_PUB}" "journalctl -u quark-coordinator.service -n 40 --no-pager" >&2 || true
  die "Coordinator did not start listening on ${COORD_PRIV}:50000 within 30s."
fi

log "Starting quark-worker on all ${#WORKER_PUBS[@]} workers in parallel..."
worker_pids=()
for i in "${!WORKER_PUBS[@]}"; do
  ssh_cmd "${WORKER_PUBS[$i]}" "systemctl daemon-reload && systemctl enable quark-worker.service && systemctl restart quark-worker.service" &
  worker_pids+=($!)
done

worker_start_failed=0
for pid in "${worker_pids[@]}"; do
  wait "${pid}" || worker_start_failed=1
done
[[ ${worker_start_failed} -eq 0 ]] || die "Failed to restart one or more worker services."

# Allow brief settle time so immediate startup errors surface before status checks.
sleep 2

log "Verifying systemd service health across coordinator and workers..."
health_failed=0

if ! ssh_cmd "${COORD_PUB}" "systemctl is-active --quiet quark-coordinator.service"; then
  printf '[deploy] UNHEALTHY: %s (quark-coordinator.service)\n' "${COORD_NAME}" >&2
  ssh_cmd "${COORD_PUB}" "journalctl -u quark-coordinator.service -n 30 --no-pager" >&2 || true
  health_failed=1
else
  log "  active: ${COORD_NAME} (${COORD_PRIV}:50000)"
fi

for i in "${!WORKER_PUBS[@]}"; do
  if ! ssh_cmd "${WORKER_PUBS[$i]}" "systemctl is-active --quiet quark-worker.service"; then
    printf '[deploy] UNHEALTHY: %s (quark-worker.service)\n' "${WORKER_NAMES[$i]}" >&2
    ssh_cmd "${WORKER_PUBS[$i]}" "journalctl -u quark-worker.service -n 30 --no-pager" >&2 || true
    health_failed=1
  else
    log "  active: ${WORKER_NAMES[$i]} (${WORKER_PRIVS[$i]}:50051)"
  fi
done

[[ ${health_failed} -eq 0 ]] || die "One or more Quark services failed health checks."

cat <<EOF

Deployment complete!
  Coordinator : http://${COORD_PRIV}:50000  (ssh ${SSH_USER}@${COORD_PUB})
  Client node : ${CLIENT_PRIV}              (ssh ${SSH_USER}@${CLIENT_PUB})
  Workers     : ${#WORKER_PUBS[@]} active
EOF
