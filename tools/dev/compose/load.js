// A k6 test for the compose cluster, with the xk6-loki extension (build-k6.sh): it pushes generated logs through the gateway, and only
// that unless READ_RATE says otherwise, so that what it measures is ingestion. Run it with ./load.sh, which passes these settings in the
// environment:
//
//   URL         the gateway                                              http://localhost:3100
//   TENANT      the tenant of every request (X-Scope-OrgID)              load
//   VUS         virtual users that push: the most push requests in flight (a push waits for the Distributor's buffer, 250 ms by
//               default), and each one makes streams of its own (the `instance` label)    16
//   RATE        push requests per second, started whatever the gateway's answers are, so a slow gateway shows as latency and as
//               dropped iterations; 0 makes every VU push again as soon as it is answered    40
//   DURATION    how long the test runs                                   1m
//   STREAMS     streams in one push request                              4
//   MIN_KB      smallest push request, KiB of log lines (a request is a random size up to MAX_KB)    32
//   MAX_KB      largest push request                                     64
//   APPS, NAMESPACES, PODS   values of the labels app, namespace and pod; with the 7 formats, 3 operating systems and one instance per
//               VU they multiply to the streams of the test             2, 1, 2
//   INSTANCES   above 0, the streams are a fixed pool: the 7 formats x 3 operating systems x INSTANCES values of the `instance` label,
//               whatever the number of VUs (APPS, NAMESPACES and PODS are not used). Without it every VU makes streams of its own, so a
//               run with more VUs creates streams all through it, and the IdService is busy creating them, which a cluster that has
//               run for a while is not    0
//   PROTOBUF    the share of push requests (0 to 1) in Loki's native format, protobuf in snappy, which promtail and Alloy send and the
//               gateway takes at about 2.3 times less CPU than JSON, on 2.6 times fewer bytes; the rest are JSON, which a 0 makes
//               all of them    1
//   READ_RATE   queries per second, which ask for the last RANGE of the streams of one app and one format; 0 pushes only    0
//               (a query costs the gateway several times what a push does, so reads change what a push test measures)
//   RANGE       how far back a query looks                               5m
//   LIMIT       lines a query asks for (the gateway caps it at 5000)     1000
import http from 'k6/http';
import { check, fail } from 'k6';
import loki from 'k6/x/loki';

const int = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : parseInt(__ENV[name], 10));
const real = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : parseFloat(__ENV[name]));
const text = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : __ENV[name]);

const host = text('URL', 'http://localhost:3100');
const tenant = text('TENANT', 'load');
const vus = int('VUS', 16);
const rate = int('RATE', 40);
const duration = text('DURATION', '1m');
const streams = int('STREAMS', 4);
const KiB = 1024;
const minBytes = int('MIN_KB', 32) * KiB;
const maxBytes = int('MAX_KB', 64) * KiB;
const readRate = int('READ_RATE', 0);
const range = text('RANGE', '5m');
const limit = int('LIMIT', 1000);

const write = rate > 0
  ? { executor: 'constant-arrival-rate', exec: 'push', rate, timeUnit: '1s', duration, preAllocatedVUs: vus, maxVUs: vus }
  : { executor: 'constant-vus', exec: 'push', vus, duration };

export const options = {
  scenarios: Object.assign(
    { write },
    readRate > 0
      ? { read: { executor: 'constant-arrival-rate', exec: 'query', rate: readRate, timeUnit: '1s', duration, preAllocatedVUs: 2, maxVUs: 20 } }
      : {},
  ),
  thresholds: {
    // a push the gateway does not take, or a query it does not answer, is a failed test
    'http_req_failed{scenario:write}': ['rate==0'],
    'http_req_failed{scenario:read}': ['rate==0'],
    // no limits: these only put the latency of each kind of request in the summary
    'http_req_duration{scenario:write}': [],
    'http_req_duration{scenario:read}': [],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// The share of the requests in Loki's native format, protobuf in snappy, which every Loki client sends; the rest are JSON.
const protobufRatio = real('PROTOBUF', 1);
const cardinality = { app: int('APPS', 2), namespace: int('NAMESPACES', 1), pod: int('PODS', 2) };
const instances = int('INSTANCES', 0);
const pool = instances > 0
  ? loki.Labels({
      format: ['apache_common', 'apache_combined', 'apache_error', 'rfc3164', 'rfc5424', 'json', 'logfmt'],
      os: ['darwin', 'linux', 'windows'],
      instance: Array.from({ length: instances }, (_, i) => `i${i}`),
    })
  : null;
const conf = new loki.Config(host.replace('://', `://${tenant}@`), 10000, protobufRatio, instances > 0 ? {} : cardinality, pool);
const client = new loki.Client(conf);

export function setup() {
  const res = http.get(`${host}/ready`);
  if (res.status !== 200) fail(`the gateway at ${host} is not ready (status ${res.status}): is the cluster up?`);
}

export function push() {
  const res = client.pushParameterized(streams, minBytes, maxBytes);
  check(res, {
    'push is 204': (r) => {
      if (r.status !== 204) console.log(`push: ${r.status} ${r.body}`);
      return r.status === 204;
    },
  });
}

export function query() {
  const app = pick(conf.labels['app']);
  const format = pick(conf.labels['format']);
  const res = client.rangeQuery(`{app="${app}", format="${format}"}`, range, limit);
  check(res, {
    'query is 200': (r) => {
      if (r.status !== 200) console.log(`query: ${r.status} ${r.body}`);
      return r.status === 200;
    },
  });
}

function pick(items) {
  return items[Math.floor(Math.random() * items.length)];
}
