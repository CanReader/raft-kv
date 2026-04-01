#!/bin/bash
echo "Stopping all raft-kv-server processes..."
pkill -f "raft-kv-server" 2>/dev/null || true
echo "Done."
