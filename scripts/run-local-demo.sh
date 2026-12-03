#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/.."
mkdir -p data/demo-cluster
exec ./bin/raftkv --demo --demo-cluster-config configs/local-demo-nodes.json \
  --http-addr 127.0.0.1:8080 --grpc-addr 127.0.0.1:9080 \
  --demo-node-seed configs/local-three-node.json --demo-node-dir data/demo-managed --demo-seed-data-dir data/demo-cluster
