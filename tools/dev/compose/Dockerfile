# syntax=docker/dockerfile:1
# The images of compose.yaml, built from the sources: nothing but Docker is needed on the host. The build context is the root of the
# repository (the .dockerignore there lets the Go sources in and nothing else), and the Go module and build caches are BuildKit cache
# mounts, so the first build downloads the dependencies (Loki's tree is large) and a later one compiles what changed.
#
#   cowboy  the cowboy binary and the Monstera admin CLI that bootstraps the nodes (the default target; every service but k6)
#   k6      k6 with the xk6-loki extension, the load generator of the k6 service (README.md, "Load test")
ARG GO_VERSION=1.27.4

FROM golang:${GO_VERSION}-alpine AS build
WORKDIR /src
ENV CGO_ENABLED=0 GOAMD64=v2 GOFLAGS=-mod=readonly
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY cmd cmd
COPY pkg pkg
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    go build -o /out/cowboy ./cmd/cowboy \
 && go build -o /out/monstera github.com/evrblk/monstera/cmd/monstera

# The versions are pinned the way build-k6.sh pins them (keep the two together): the k6 is the one the extension's go.mod names, the
# extension does not build against newer k6 releases, and a newer xk6-loki than v1.0.3 is not tagged yet.
FROM golang:${GO_VERSION}-alpine AS k6build
ARG XK6=v1.5.1
ARG K6=v0.51.1-0.20240610082146-1f01a9bc2365
ARG XK6_LOKI=v1.0.3
RUN apk add --no-cache git
ENV CGO_ENABLED=0
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    GOBIN=/usr/local/bin go install go.k6.io/xk6/cmd/xk6@${XK6} \
 && mkdir -p /out \
 && xk6 build ${K6} --with github.com/grafana/xk6-loki@${XK6_LOKI} --output /out/k6

FROM alpine:3.22 AS k6
COPY --from=k6build /out/k6 /usr/local/bin/k6

FROM alpine:3.22 AS cowboy
RUN adduser -D -u 10001 cowboy \
 && mkdir -p /data /objects /config \
 && chown cowboy /data /objects /config
COPY --from=build /out/cowboy /out/monstera /usr/local/bin/
COPY tools/dev/compose/cluster-config.sh tools/dev/compose/bootstrap.sh /usr/local/bin/
USER cowboy
ENTRYPOINT ["cowboy"]
