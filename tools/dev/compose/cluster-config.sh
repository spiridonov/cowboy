#!/bin/sh
# Writes the cluster config the nodes are bootstrapped with: three nodes in three zones, every shard on all three. The shard counts are
# part of the cluster's data, so a config is made once for a volume and kept; `docker compose down -v` starts over with new counts.
# NODES says which nodes: id=host:port=zone, separated by spaces (the default is the three of compose.yaml; tools/dev/k8s names its own).
set -eu

out=/config/cluster_config.json
if [ -f "$out" ]; then
  echo "$out exists; keeping it"
  exit 0
fi

set --
for node in ${NODES:-node-1=node-1:9000=zone-a node-2=node-2:9000=zone-b node-3=node-3:9000=zone-c}; do
  id=${node%%=*}
  rest=${node#*=}
  set -- "$@" --node-id="$id" --node-address="${rest%%=*}" --node-zone="${rest#*=}"
done
monstera config init "$@" --output="$out"

add() { # name shards
  monstera config add-application --config="$out" --name="$1" --implementation="$1" --shards-count="$2"
}
add CowboyIdService "${IDSERVICE_SHARDS:-2}"
add CowboyStagingService "${STAGING_SHARDS:-2}"
add CowboyIngester "${INGESTER_SHARDS:-4}"
add CowboyIndexer "${INDEXER_SHARDS:-2}"
echo "wrote $out"
