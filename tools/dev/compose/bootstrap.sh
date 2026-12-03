#!/bin/sh
# Provisions the nodes with their ids and the cluster config. A fresh node comes up unprovisioned and waits for this; bootstrapping is
# idempotent, so it is safe on a cluster that is already running. The nodes may not be listening yet: try until they are.
set -eu

for i in $(seq 1 60); do
  if monstera cluster bootstrap-nodes --config=/config/cluster_config.json --timeout=5s; then
    exit 0
  fi
  echo "bootstrap attempt $i failed; trying again"
  sleep 2
done
echo "the nodes were not bootstrapped" >&2
exit 1
