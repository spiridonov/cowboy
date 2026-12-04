#!/usr/bin/env bash
# Builds the images of the cluster for linux/amd64 and linux/arm64 and pushes them to Docker Hub:
#   spiridonov1/cowboy      the cowboy binary and the Monstera admin CLI (nodes, gateway, bootstrap)
#   spiridonov1/cowboy-k6   k6 with the xk6-loki extension (load.sh)
# each as :dev, which kustomization.yaml names, and as :<git sha> (-dirty when the tree has changes). It needs Docker with buildx, and
# `docker login` to the account the repositories are in. REPO (default spiridonov1) names the account, PLATFORMS the platforms. The
# first build downloads the Go dependencies and takes a while; a later one is cached in the builder.
set -euo pipefail
cd "$(dirname "$0")/../../.."
repo=${REPO:-spiridonov1}
platforms=${PLATFORMS:-linux/amd64,linux/arm64}
sha=$(git rev-parse --short HEAD)
git diff --quiet HEAD -- . || sha=$sha-dirty

# a builder that makes images of more than one platform (Docker's default one does not, without the containerd image store)
docker buildx inspect cowboy-builder >/dev/null 2>&1 || docker buildx create --name cowboy-builder --driver docker-container >/dev/null

for target in cowboy k6; do
  image=$repo/cowboy
  [ "$target" = k6 ] && image=$repo/cowboy-k6
  echo "== $image:dev and :$sha for $platforms"
  docker buildx build --builder cowboy-builder --platform "$platforms" \
    -f tools/dev/compose/Dockerfile --target "$target" \
    -t "$image:dev" -t "$image:$sha" --push .
done
