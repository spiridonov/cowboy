#!/usr/bin/env bash
# Starts a real Loki (grafana/loki, a release) in the compose network as `loki-ref`, the reference that `queryload diff` compares the gateway with.
# It runs Loki's own local-config with the limits of a test: nothing that Loki adds on its own (the service name label, the detected level
# metadata), no rate limits that a seed would hit, and the series limit of the gateway. Its data is in the container, so running this again starts
# it empty. Seed it with `queryload seed -url http://loki-ref:3100 -c 1` (one connection, so that the lines of a stream arrive in order, which Loki
# wants) and with lines that are less than 3 hours old (-start), or Loki's queriers do not ask its ingesters for them.
#
#   ./loki-ref.sh [image]       default grafana/loki:3.5.0
set -euo pipefail
cd "$(dirname "$0")"
image=${1:-grafana/loki:3.5.0}
cfg=$(mktemp)
trap 'rm -f "$cfg"' EXIT
docker run --rm --entrypoint cat "$image" /etc/loki/local-config.yaml >"$cfg"
cat >>"$cfg" <<'YAML'

limits_config:
  discover_service_name: []
  discover_log_levels: false
  allow_structured_metadata: true
  reject_old_samples_max_age: 720h
  ingestion_rate_mb: 2000
  ingestion_burst_size_mb: 2000
  per_stream_rate_limit: 2000MB
  per_stream_rate_limit_burst: 2000MB
  max_entries_limit_per_query: 5000
  max_query_series: 500
YAML
docker rm -f loki-ref >/dev/null 2>&1 || true
docker run -d --name loki-ref --network cowboy_default -v "$cfg:/etc/loki/ref.yaml:ro" "$image" -config.file=/etc/loki/ref.yaml >/dev/null
# the container reads the file at start; the temporary file is not needed after that
for _ in $(seq 1 60); do
  if docker run --rm --network cowboy_default alpine:latest wget -qO- http://loki-ref:3100/ready 2>/dev/null | grep -q ready; then break; fi
  sleep 3
done
sleep 20 # ready is before its ring has its ingester
echo "loki-ref is up: http://loki-ref:3100 in the network cowboy_default"
