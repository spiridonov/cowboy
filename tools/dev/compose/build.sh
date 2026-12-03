#!/usr/bin/env bash
# Builds the binaries the image holds, on the host, for the architecture of the Docker engine: bin/cowboy and bin/monstera (the
# Monstera admin CLI that bootstraps the nodes). The module imports a local Loki checkout (../loki, DESIGN.md 3.2), which a build inside
# the image could not see, so the image only copies the binaries.
set -euo pipefail

cd "$(dirname "$0")/../../.."

case "$(docker info --format '{{.Architecture}}')" in
  aarch64 | arm64) arch=arm64 ;;
  x86_64 | amd64) arch=amd64 ;;
  *) echo "unknown Docker architecture: $(docker info --format '{{.Architecture}}')" >&2; exit 1 ;;
esac

out=tools/dev/compose/bin
mkdir -p "$out"
export GOOS=linux GOARCH="$arch" CGO_ENABLED=0
[ "$arch" = amd64 ] && export GOAMD64=v2
echo "building linux/$arch into $out"
go build -o "$out/cowboy" ./cmd/cowboy
go build -o "$out/monstera" github.com/evrblk/monstera/cmd/monstera
