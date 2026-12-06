#!/usr/bin/env bash
# Sets how many Monstera nodes the cluster has: ./nodes.sh 6. It writes the list of nodes in config.yaml (MONSTERA_NODES and NODES) and the
# replicas of the StatefulSet in nodes.yaml, and nothing else; the cluster config is made from them when the bootstrap job runs, so a change
# needs ./down.sh and ./up.sh (and so does a change of the shard counts, which are in config.yaml too). Monstera needs three nodes at least,
# and puts the three replicas of each shard on three of them, chosen at random: with more nodes each holds a part of the shards, and so
# of the lines, which is what lets the cluster take more than one volume's throughput. The zone of a node is its number modulo three
# (zone-a, -b, -c), which nodes.yaml says the same way.
set -euo pipefail
cd "$(dirname "$0")"
n=${1-}
if ! [[ "$n" =~ ^[0-9]+$ ]] || [ "$n" -lt 3 ]; then
  echo "usage: $0 NODES   (a number, 3 or more)" >&2
  exit 1
fi

zones=(zone-a zone-b zone-c)
addresses=""
nodes=""
for ((i = 0; i < n; i++)); do
  host=cowboy-node-$i.cowboy-nodes:9000
  addresses+="${addresses:+,}$host"
  nodes+="${nodes:+ }cowboy-node-$i=$host=${zones[i % 3]}"
done

edit() { # file, then the awk program that rewrites it
  local file=$1 tmp
  shift
  tmp=$(mktemp)
  awk "$@" "$file" >"$tmp"
  cat "$tmp" >"$file" # not mv: the file keeps its mode
  rm -f "$tmp"
}
edit config.yaml -v addresses="$addresses" -v nodes="$nodes" '
  /^  MONSTERA_NODES: / { print "  MONSTERA_NODES: \"" addresses "\""; next }
  /^  NODES: /          { print "  NODES: \"" nodes "\""; next }
  { print }'
edit nodes.yaml -v n="$n" '
  /^  replicas: [0-9]+/ { print "  replicas: " n " # set by nodes.sh, with NODES in config.yaml: this is not a setting of its own"; next }
  { print }'
echo "$n nodes: config.yaml and nodes.yaml written; ./down.sh and ./up.sh start the cluster with them"
