#!/usr/bin/env bash
set -Eeuo pipefail

# Launch a local micro-cache cluster backed by sled storage. Nodes run in the
# background; press Ctrl+C to stop all of them at once.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_PATH="${ROOT_DIR}/target/release/micro-cache"
DATA_ROOT="${ROOT_DIR}/data"

# Configure the cluster topology here: node-id:host:port per entry.
NODES=(
  "node-a:127.0.0.1:4100"
  "node-b:127.0.0.1:4101"
  "node-c:127.0.0.1:4102"
)

# Override at runtime: `REPLICATION_FACTOR=3 ./scripts/run_cluster.sh`
REPLICATION_FACTOR="${REPLICATION_FACTOR:-2}"

build_binary() {
  echo "Building micro-cache release binary..." >&2
  (cd "${ROOT_DIR}" && cargo build --release >/dev/null)
}

cleanup() {
  echo "\nShutting down cluster..." >&2
  for pid in "${PIDS[@]}"; do
    if [[ -n "${pid}" ]]; then
      kill "${pid}" 2>/dev/null || true
    fi
  done
  if ((${#PIDS[@]})); then
    wait "${PIDS[@]}" 2>/dev/null || true
  fi
}

build_binary
mkdir -p "${DATA_ROOT}"

trap cleanup INT TERM

PIDS=()

for node in "${NODES[@]}"; do
  IFS=":" read -r node_id host port <<<"${node}"
  data_dir="${DATA_ROOT}/${node_id}"
  mkdir -p "${data_dir}"

  peers=()
  for other in "${NODES[@]}"; do
    IFS=":" read -r other_id other_host other_port <<<"${other}"
    if [[ "${other_id}" != "${node_id}" ]]; then
      peers+=("--peer" "${other_id}=http://${other_host}:${other_port}")
    fi
  done

  echo "Starting ${node_id} on ${host}:${port} (data: ${data_dir})" >&2
  RUST_LOG="${RUST_LOG:-info}" "${BIN_PATH}" \
    --node-id "${node_id}" \
    --listen-addr "${host}:${port}" \
    --advertise-addr "http://${host}:${port}" \
    --store sled \
    --data-dir "${data_dir}" \
    --replication-factor "${REPLICATION_FACTOR}" \
    "${peers[@]}" \
    &

  PIDS+=("$!")
done

echo "Cluster is running. Use Ctrl+C to terminate." >&2
wait "${PIDS[@]}"
