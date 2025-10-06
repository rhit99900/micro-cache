# Micro Cache

Distributed HTTP cache service implemented in Rust. Nodes participate in a consistent hash ring and forward requests to the node responsible for each key. The service supports both in-memory and persistent (sled) storage backends.

## Features
- HTTP API for `GET`, `PUT`, and `DELETE` cache operations
- Consistent hashing with virtual nodes for key distribution
- Automatic request forwarding between peers based on hash ownership
- Pluggable storage backends: in-memory hash map or sled embedded database
- Configurable replication factor for multi-node durability
- Health endpoint that reports cluster membership information

## Prerequisites
- Rust toolchain (1.75 or newer recommended) with `cargo`
- Optional: `sled` backend requires write access to the configured data directory

## Building
```bash
cargo build
```

Create an optimized binary for deployment:
```bash
cargo build --release
```

## Running a Node
Start a single node with in-memory storage:
```bash
cargo run -- \
  --node-id node-a \
  --listen-addr 127.0.0.1:4000
```

Key options:
- `--node-id` (**required**) unique identifier for this node
- `--listen-addr` address to bind the HTTP server (defaults to `127.0.0.1:4000`)
- `--advertise-addr` base URL other nodes should use to reach this node (defaults to `http://<listen-addr>`)
- `--store` storage backend (`in-memory` or `sled`, defaults to `in-memory`)
- `--data-dir` directory for sled data (required when `--store sled`)
- `--peer` repeated flag for each other node in the format `id=http://host:port`
- `--virtual-nodes` number of consistent-hash virtual nodes (defaults to `128`)
- `--replication-factor` number of replicas for each key (defaults to `1` and must not exceed cluster size)

## Forming a Cluster
Example with three nodes on the same machine:

**Terminal 1**
```bash
cargo run -- \
  --node-id node-a \
  --listen-addr 127.0.0.1:4000 \
  --peer node-b=http://127.0.0.1:4001 \
  --peer node-c=http://127.0.0.1:4002
```

**Terminal 2**
```bash
cargo run -- \
  --node-id node-b \
  --listen-addr 127.0.0.1:4001 \
  --peer node-a=http://127.0.0.1:4000 \
  --peer node-c=http://127.0.0.1:4002
```

**Terminal 3**
```bash
cargo run -- \
  --node-id node-c \
  --listen-addr 127.0.0.1:4002 \
  --peer node-a=http://127.0.0.1:4000 \
  --peer node-b=http://127.0.0.1:4001
```

Each node announces the full cluster membership on startup. A request sent to any node will be forwarded to the node responsible for the key according to the hash ring.

### Replication

To persist each key on multiple nodes, start every node with the same `--replication-factor` value (for example `--replication-factor 2`). The cache forwards write and delete operations to the full replica set while reads go to the primary owner selected by the hash ring. The replication factor must not exceed the number of nodes in the cluster.

### Helper Script (sled-backed cluster)

Use the provided helper to launch three sled-backed nodes with persistent state:

```bash
./scripts/run_cluster.sh
```

The script builds the release binary, creates per-node data directories under `./data`, and starts the processes in the background. Press `Ctrl+C` to stop all nodes together. Override the replication factor at launch with `REPLICATION_FACTOR=3 ./scripts/run_cluster.sh`.

## API Usage
Store a value (raw request body is cached as bytes):
```bash
curl -X PUT http://127.0.0.1:4000/cache/hello -d 'world'
```

Retrieve a value:
```bash
curl http://127.0.0.1:4000/cache/hello
```

Delete a value:
```bash
curl -X DELETE http://127.0.0.1:4000/cache/hello -i
```

Health and cluster status:
```bash
curl http://127.0.0.1:4000/health | jq
```

## Deployment Notes
1. Build a release binary: `cargo build --release`.
2. Copy `target/release/micro-cache` to your deployment host(s).
3. Provide a configuration wrapper (systemd, container entrypoint, etc.) that supplies the CLI flags described above.
4. Set `RUST_LOG=info` (or `debug` for verbose tracing) before starting the service.
5. For persistent storage, create and mount the `--data-dir` directory and ensure the service user can write to it.

Example systemd unit snippet:
```ini
[Unit]
Description=Micro Cache Node
After=network.target

[Service]
ExecStart=/opt/micro-cache/micro-cache \
  --node-id node-a \
  --listen-addr 0.0.0.0:4000 \
  --advertise-addr http://cache-a.internal:4000 \
  --peer node-b=http://cache-b.internal:4000 \
  --store sled \
  --data-dir /var/lib/micro-cache
Restart=on-failure
Environment=RUST_LOG=info
User=cache
Group=cache

[Install]
WantedBy=multi-user.target
```

To containerize, build the release binary and copy it into a minimal base image (e.g. `FROM gcr.io/distroless/cc`) alongside an entrypoint script that forwards the desired flags.

## Development Tips
- Enable debug logging: `RUST_LOG=debug cargo run -- ...`
- Run `cargo fmt` before committing changes.
- Execute `cargo test` or `cargo check` to validate builds (service currently has executable entrypoint only).

## Limitations & Next Steps
- Cluster membership is static; add discovery for dynamic scaling.
- Replication broadcasts to every replica and succeeds only when all acknowledgements succeed; add quorum writes and hinted handoff for higher availability.
- The HTTP API uses raw bytes; add optional content-type metadata or JSON bodies for richer semantics.
