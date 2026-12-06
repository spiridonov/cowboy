#!/usr/bin/env bash
# Pushes lines through the gateway of the compose cluster and reads them back three times: while they are only in the Ingesters
# (the recent reads), after their runs are flushed to chunks and the Ingesters stop serving them (the chunk reads), and it waits for the
# collector to delete the staging objects. Every other line has structured metadata (a trace_id), which each read must bring back, and a query
# that filters on it must find the one line. Needs the cluster up (README.md), curl and jq.
set -euo pipefail
cd "$(dirname "$0")"

URL=${URL:-http://localhost:3100}
TENANT=${TENANT:-smoke-$(date +%s)}
STREAMS=${STREAMS:-8}
LINES=${LINES:-50}
total=$((STREAMS * LINES))
[ "$total" -le 5000 ] || { echo "STREAMS x LINES must be at most 5000, the most one query returns" >&2; exit 1; }
start=$(date +%s)
step() { printf '[%3ds] %s\n' $(($(date +%s) - start)) "$*"; }
objects() { docker compose exec -T gateway sh -c "find /objects/$1 -type f 2>/dev/null | wc -l" | tr -d ' \r'; }

# the count of lines the gateway returns for the tenant
count() {
  curl -fsS -G -H "X-Scope-OrgID: $TENANT" "$URL/loki/api/v1/query_range" \
    --data-urlencode 'query={app="smoke"}' --data-urlencode 'limit=5000' \
    --data-urlencode "start=$(( $(date +%s) - 3600 ))000000000" --data-urlencode "end=$(( $(date +%s) + 3600 ))000000000" |
    jq '[.data.result[].values[]] | length'
}
# the lines that come back with structured metadata (the categorized form of the response), and the lines that a filter on one of them finds
meta_count() {
  curl -fsS -G -H "X-Scope-OrgID: $TENANT" -H 'X-Loki-Response-Encoding-Flags: categorize-labels' "$URL/loki/api/v1/query_range" \
    --data-urlencode 'query={app="smoke"}' --data-urlencode 'limit=5000' \
    --data-urlencode "start=$(( $(date +%s) - 3600 ))000000000" --data-urlencode "end=$(( $(date +%s) + 3600 ))000000000" |
    jq '[.data.result[].values[] | select(length == 3 and .[2].structuredMetadata.trace_id != null)] | length'
}
filtered_count() {
  curl -fsS -G -H "X-Scope-OrgID: $TENANT" -H 'X-Loki-Response-Encoding-Flags: categorize-labels' "$URL/loki/api/v1/query_range" \
    --data-urlencode 'query={app="smoke"} | trace_id="t1-0"' --data-urlencode 'limit=5000' \
    --data-urlencode "start=$(( $(date +%s) - 3600 ))000000000" --data-urlencode "end=$(( $(date +%s) + 3600 ))000000000" |
    jq '[.data.result[].values[]] | length'
}
wait_for() { # description timeout command...
  local what=$1 timeout=$2 got=-1
  shift 2
  for _ in $(seq 1 "$timeout"); do
    got=$("$@" 2>/dev/null || echo -1)
    if [ "$got" = "$EXPECT" ]; then return 0; fi
    sleep 1
  done
  echo "FAILED: $what: expected $EXPECT, got $got" >&2
  exit 1
}

curl -fsS "$URL/ready" >/dev/null || { echo "the gateway at $URL is not ready: is the cluster up?" >&2; exit 1; }
chunks_before=$(objects chunks)

step "pushing $total lines in $STREAMS streams as tenant $TENANT"
now=$(date +%s)
for s in $(seq 1 "$STREAMS"); do
  jq -nc --arg s "$s" --argjson now "$now" --argjson n "$LINES" \
    '{streams: [{stream: {app: "smoke", stream: $s}, values: [range($n) | [(($now * 1000000000) + . | tostring), "line \(.) of stream \($s)"] + (if . % 2 == 0 then [{trace_id: "t\($s)-\(.)"}] else [] end)]}]}' |
    curl -fsS -o /dev/null -H "X-Scope-OrgID: $TENANT" -H 'Content-Type: application/json' --data-binary @- "$URL/loki/api/v1/push"
done
step "pushed and acknowledged"

EXPECT=$total wait_for "the lines are readable from the Ingesters" 30 count
step "read $total lines back (recent reads)"
metas=$(( STREAMS * ((LINES + 1) / 2) ))
EXPECT=$metas wait_for "the metadata is read from the Ingesters" 10 meta_count
EXPECT=1 wait_for "a filter on the metadata finds one line (the Ingesters)" 10 filtered_count
step "$metas lines have their structured metadata, and a filter on it finds the one line (recent reads)"

chunks_grew() { [ "$(objects chunks)" -gt "$chunks_before" ] && echo 1 || echo 0; }
EXPECT=1 wait_for "the runs are flushed to chunks" 90 chunks_grew
step "chunks are in the object store ($(objects chunks) of them)"

# the nodes stop serving flushed lines after LOCAL_RETAIN; what is read now comes from the chunks
sleep "$(( ${LOCAL_RETAIN_SECONDS:-10} + 5 ))"
EXPECT=$total wait_for "the lines are readable from the chunks" 30 count
step "read $total lines back (chunk reads)"
EXPECT=$metas wait_for "the metadata is read from the chunks" 10 meta_count
EXPECT=1 wait_for "a filter on the metadata finds one line (the chunks)" 10 filtered_count
step "$metas lines have their structured metadata, and a filter on it finds the one line (chunk reads)"

EXPECT=0 wait_for "the collector deletes the staging objects" 120 objects staging
step "no staging objects are left: the collector deleted them"
echo "OK"
