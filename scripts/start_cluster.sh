#!/bin/bash
set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
cd "$PROJECT_DIR"

echo "Building project..."
cargo build --release

echo "Cleaning up old data..."
rm -rf data/

echo "Starting 3-node Raft cluster..."

RUST_LOG=info cargo run --release --bin raft-kv-server -- --config config/node1.toml &
PID1=$!
echo "Node 1 started (PID: $PID1)"

RUST_LOG=info cargo run --release --bin raft-kv-server -- --config config/node2.toml &
PID2=$!
echo "Node 2 started (PID: $PID2)"

RUST_LOG=info cargo run --release --bin raft-kv-server -- --config config/node3.toml &
PID3=$!
echo "Node 3 started (PID: $PID3)"

echo ""
echo "Cluster is running!"
echo "  Node 1: 127.0.0.1:50051 (PID: $PID1)"
echo "  Node 2: 127.0.0.1:50052 (PID: $PID2)"
echo "  Node 3: 127.0.0.1:50053 (PID: $PID3)"
echo ""
echo "Use the client:"
echo "  cargo run --release --bin raft-kv-client -- put mykey myvalue"
echo "  cargo run --release --bin raft-kv-client -- get mykey"
echo "  cargo run --release --bin raft-kv-client -- delete mykey"
echo "  cargo run --release --bin raft-kv-client -- status"
echo ""
echo "Press Ctrl+C to stop all nodes"

trap "kill $PID1 $PID2 $PID3 2>/dev/null; exit" SIGINT SIGTERM
wait
