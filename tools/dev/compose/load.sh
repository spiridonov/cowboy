#!/usr/bin/env bash
# Runs the k6 load test (load.js) against the compose cluster. On the host it builds bin/k6 first when it is not there. The settings are
# environment variables, listed at the top of load.js; any other argument goes to `k6 run`.
#
#   ./load.sh                              40 push requests a second for a minute (from 16 VUs); no queries
#   VUS=64 RATE=200 DURATION=5m ./load.sh  200 push requests a second, from 64 VUs, for five minutes
#   IN_NETWORK=1 VUS=800 RATE=1600 INSTANCES=64 ./load.sh   the same, with k6 inside the compose network (the k6 service of compose.yaml)
#
# On the host, the pushes go through Docker Desktop's port forward, which carries about 90 MB/s. Past that, and for what the cluster
# itself takes, run k6 in the network: IN_NETWORK=1 starts the cluster if it is not up and runs the k6 service (built from the Dockerfile,
# so nothing is needed but Docker) as a container on it.
set -euo pipefail
cd "$(dirname "$0")"

if [ -n "${IN_NETWORK-}" ]; then
  # Only the k6 image is built here, never `run --build`: that builds the cowboy image too, and a build is never byte for byte the same
  # (the image config holds the build time), so compose finds the running nodes and gateway on an image that is no longer the tag's and
  # recreates them, in the middle of the test. (Nodes that are recreated come back on the Raft log of a core that has already applied it,
  # which Monstera does not take yet.) A cowboy image that is missing is still built by `run`.
  docker compose --profile load build k6
  exec docker compose --profile load run --rm k6 "$@"
fi

[ -x bin/k6 ] || ./build-k6.sh

settings=()
for name in URL TENANT VUS RATE DURATION STREAMS MIN_KB MAX_KB APPS NAMESPACES PODS INSTANCES PROTOBUF READ_RATE RANGE LIMIT; do
  [ -z "${!name-}" ] || settings+=(-e "$name=${!name}")
done
exec bin/k6 run ${settings[@]+"${settings[@]}"} "$@" load.js
