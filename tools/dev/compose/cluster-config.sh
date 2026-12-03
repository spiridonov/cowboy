#!/bin/sh
# Writes the cluster config the nodes are bootstrapped with: three nodes in three zones, every shard on all three. The shard counts are
# part of the cluster's data, so a config is made once for a volume and kept; `docker compose down -v` starts over with new counts.
set -eu

out=/config/cluster_config.json
if [ -f "$out" ]; then
  echo "$out exists; keeping it"
  exit 0
fi

monstera config init \
  --node-id=node-1 --node-address=node-1:9000 --node-zone=zone-a \
  --node-id=node-2 --node-address=node-2:9000 --node-zone=zone-b \
  --node-id=node-3 --node-address=node-3:9000 --node-zone=zone-c \
  --output="$out"

add() { # name shards
  monstera config add-application --config="$out" --name="$1" --implementation="$1" --shards-count="$2"
}
add CowboyIdService "${IDSERVICE_SHARDS:-2}"
add CowboyStagingService "${STAGING_SHARDS:-2}"
add CowboyIngester "${INGESTER_SHARDS:-4}"
add CowboyIndexer "${INDEXER_SHARDS:-2}"
echo "wrote $out"
