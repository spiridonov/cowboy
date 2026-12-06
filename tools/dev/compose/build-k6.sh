#!/usr/bin/env bash
# Builds bin/k6 for this machine: Grafana k6 with the xk6-loki extension, the load generator the Loki project uses for its own write and
# read tests (https://github.com/grafana/xk6-loki, "Using k6 for load testing" in the Loki docs), and with ../loadgen, the extension of
# the realistic load test (load-realistic.js). load.sh runs it on the host; the k6 service
# of compose.yaml has a Linux one of its own, built by the Dockerfile (IN_NETWORK=1 ./load.sh). It needs Go and network access to the Go module
# proxy. The versions are pinned, and the same in the Dockerfile (keep the two together): the k6 is the one the extension's go.mod names (the
# extension does not build against newer k6 releases), and a newer xk6-loki than v1.0.3 is not tagged yet.
set -euo pipefail

XK6=v1.5.1
K6=v0.51.1-0.20240610082146-1f01a9bc2365
XK6_LOKI=v1.0.3

here="$(cd "$(dirname "$0")" && pwd)"
out="$here/bin"
loadgen="$(cd "$here/../loadgen" && pwd)"
mkdir -p "$out"

# outside the module: xk6 makes a module of its own and must not see this one
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
GOBIN="$work/bin" go install "go.k6.io/xk6/cmd/xk6@$XK6"
"$work/bin/xk6" build "$K6" --with "github.com/grafana/xk6-loki@$XK6_LOKI" \
  --with "github.com/spiridonov/cowboy/tools/dev/loadgen=$loadgen" --output "$out/k6"
"$out/k6" version
