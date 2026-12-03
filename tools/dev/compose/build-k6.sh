#!/usr/bin/env bash
# Builds Grafana k6 with the xk6-loki extension, the load generator the Loki project uses for its own write and read tests
# (https://github.com/grafana/xk6-loki, "Using k6 for load testing" in the Loki docs): bin/k6 for this machine, which load.sh runs, and
# bin/k6-linux for the Docker engine, which the k6 service of compose.yaml runs inside the compose network (IN_NETWORK=1 ./load.sh). It needs
# Go and network access to the Go module proxy; the Linux one needs a Docker engine to ask for its architecture. The versions are pinned: the
# k6 is the one the extension's go.mod names (the extension does not build against newer k6 releases), and a newer xk6-loki than v1.0.3 is
# not tagged yet.
set -euo pipefail

XK6=v1.5.1
K6=v0.51.1-0.20240610082146-1f01a9bc2365
XK6_LOKI=v1.0.3

out="$(cd "$(dirname "$0")" && pwd)/bin"
mkdir -p "$out"

# outside the module: xk6 makes a module of its own and must not see this one
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
# xk6 is installed and run as a program of this machine; the k6 it builds is for the machine named by GOOS and GOARCH
GOBIN="$work/bin" go install "go.k6.io/xk6/cmd/xk6@$XK6"
build() { "$work/bin/xk6" build "$K6" --with "github.com/grafana/xk6-loki@$XK6_LOKI" --output "$1"; }

build "$out/k6"
"$out/k6" version

if arch=$(docker info --format '{{.Architecture}}' 2>/dev/null); then
  case "$arch" in
    aarch64 | arm64) arch=arm64 ;;
    x86_64 | amd64) arch=amd64 ;;
    *) echo "unknown Docker architecture: $arch" >&2; exit 1 ;;
  esac
  echo "building linux/$arch into $out/k6-linux"
  GOOS=linux GOARCH="$arch" CGO_ENABLED=0 build "$out/k6-linux"
else
  echo "no Docker engine to ask: bin/k6-linux, for the k6 service of compose.yaml, is not built" >&2
fi
