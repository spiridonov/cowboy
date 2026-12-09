// The realistic load test: a k6 script that pushes what a large production cell receives, as far as a generator can say it (the extension
// k6/x/cowboyload, tools/dev/loadgen; README.md, "The realistic load"). Not the synthetic one of load.js, whose lines are 150 B of
// repetitive access logs in a few thousand streams:
//
//   * log lines of nine kinds of services (logfmt, JSON, nginx, a proxy sidecar's, Kubernetes, Java and Python, a database's, big JSON
//     payloads), a mean line of about 770 B, that compress 3x to 4x with snappy and 5x to 6x with zstd, as the cell's chunks do;
//   * 3,702 tenants of the sizes of that cell (the biggest has 20% of the bytes, the top 10 have 74%, the 3,600 smallest 2%), each pushing
//     requests of its own size (48 KiB at 20 MB/s, 1.5 KiB at the smallest): 30k pushes a second at 1.9 GB/s;
//   * millions of streams: 1M for each GB/s, thick and thin (a lognormal spread of their rates: the busiest tenth of a tenant's streams has
//     three quarters of its bytes, the median stream a line every few seconds), with Kubernetes labels (app, cluster, container, job,
//     namespace, pod, stream), whose pod is replaced after about two hours, so that there is a steady stream of new streams;
//   * a seeding pass first, which makes every stream known to the cluster (a cell that has run for a while knows its streams).
//
// Run it with ./load.sh LOAD=realistic (tools/dev/k8s), one pod of an indexed Job for each GEN_PODS; the settings, in the environment:
//
//   URL           the gateway                                              http://localhost:3100
//   GEN_PODS      how many pods run this script, and which one this is (JOB_COMPLETION_INDEX, which an indexed Job sets): a pod makes the
//                 lines of its own share of the streams of every tenant    1, 0
//   MBPS          MB/s of lines this pod pushes (0: the seeding pass only)    50
//   TOTAL_STREAMS active streams of all pods                               2000000
//   CELL_MBPS     the size of the cell whose pushes these are, in MB/s of lines: a tenant that sends more sends bigger pushes (48 KiB at 20 MB/s,
//                 1.5 KiB at the smallest), so a run that sends less than the cell (MBPS) still makes pushes of the cell's sizes: 55 KiB and 74
//                 lines on average at 1900, as the cell has them, and not smaller ones   1900
//   STRUCTURED    1: 85% of the streams carry structured metadata (a pod's UID, node, container and namespace on every line, and a level and
//                 often a trace and a span on each: 190 B of names and values a line on average, as the cell has), 0: none   1
//   TENANTS       tenants                                                  3702
//   VUS           virtual users: the most pushes in flight                  400
//   DURATION      how long the load runs, after the seeding pass           1m
//   SEED_RATE     requests a second of the seeding pass, each of up to 200 streams, one line each, of every pod (0: no seeding pass)    40
//   SEED_STREAMS  streams a second a pod makes known in the seeding pass: the cluster creates this times GEN_PODS a second    800
//   SEED_SECONDS  how long the seeding pass is given, the same for every pod, before the load starts (the pod with the most tenants needs
//                 its requests over SEED_RATE, and its streams over SEED_STREAMS)    300
//   LIFETIME      mean seconds a stream's labels live before its pod is replaced    7200
//   BURST         mean lines a stream gets in one push                     3
//   SIGMA         spread of the rates of a tenant's streams (lognormal)    2
//   RAMP_SECONDS  seconds over which the rate of the load grows from a tenth to all of it, at its start, as the traffic of a gateway that was just
//                 started does (its cache of streams is empty and fills as the streams are seen)    0
//   RUNGS         a ladder instead of one rate: fractions of the rate that MBPS gives, each with how long it is held, as "0.36:25m,0.6:15m,1:20m"
//                 (DURATION is then the sum of them, and RAMP_SECONDS only the climb to the first rung): to find the rate that a cluster takes in
//                 one run, with a pace check at each step (tools/dev/k8s/pace-report.py)    (none)
//   RUNG_RAMP     seconds in which the rate climbs from a rung to the next    120
//   SEED          the seed of every random choice: the same seed makes the same streams and lines    1
import http from 'k6/http';
import { check, fail } from 'k6';
import { Counter } from 'k6/metrics';
import cowboy from 'k6/x/cowboyload';

const int = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : parseInt(__ENV[name], 10));
const real = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : parseFloat(__ENV[name]));
const text = (name, fallback) => (__ENV[name] === undefined || __ENV[name] === '' ? fallback : __ENV[name]);

const host = text('URL', 'http://localhost:3100');
const pods = int('GEN_PODS', 1);
const pod = int('JOB_COMPLETION_INDEX', 0);
const mbps = real('MBPS', 50);
const vus = int('VUS', 400);
const duration = text('DURATION', '1m');
const seedRate = int('SEED_RATE', 40);
const ramp = int('RAMP_SECONDS', 0);
const rungs = text('RUNGS', '').split(',').filter((x) => x !== '').map((x) => {
  const [frac, hold] = x.split(':');
  if (!(parseFloat(frac) > 0) || !hold) fail(`RUNGS: "${x}" is not fraction:duration`);
  return { frac: parseFloat(frac), hold };
});
const rungRamp = int('RUNG_RAMP', 120);

const gen = cowboy.open({
  seed: int('SEED', 1),
  tenants: int('TENANTS', 3702),
  streams: int('TOTAL_STREAMS', 2000000),
  pods,
  pod,
  sigma: real('SIGMA', 2),
  lifetimeSec: real('LIFETIME', 7200),
  burst: real('BURST', 3),
  totalMBps: real('CELL_MBPS', 1900),
  metaShare: int('STRUCTURED', 1) === 0 ? 0 : 0.85,
  seedStreams: 200,
  seedPerSec: real('SEED_STREAMS', 800),
});

const seedRequests = seedRate > 0 ? gen.seedRequests() : 0;
const seedSeconds = seedRate > 0 ? int('SEED_SECONDS', 300) : 0;
const rate = mbps > 0 ? Math.max(1, Math.round((mbps * 1e6) / gen.meanRequestBytes())) : 0;

const scenarios = {};
if (seedRate > 0) {
  scenarios.seed = { executor: 'constant-arrival-rate', exec: 'seed', rate: seedRate, timeUnit: '1s', duration: `${seedSeconds + 5}s`, preAllocatedVUs: Math.min(vus, 200), maxVUs: Math.min(vus, 200) };
}
if (rate > 0) {
  const startTime = `${seedRate > 0 ? seedSeconds + 15 : 0}s`;
  if (rungs.length > 0) {
    // a tenth of the first rung, a climb to it, and for each rung its hold and the climb to the next
    const at = (r) => Math.max(1, Math.round(rate * r.frac));
    const stages = [];
    rungs.forEach((r, i) => {
      stages.push({ duration: `${i === 0 ? Math.max(ramp, rungRamp) : rungRamp}s`, target: at(r) });
      stages.push({ duration: r.hold, target: at(r) });
    });
    scenarios.write = { executor: 'ramping-arrival-rate', exec: 'push', startRate: Math.max(1, Math.round(at(rungs[0]) / 10)), timeUnit: '1s', startTime, preAllocatedVUs: vus, maxVUs: vus, stages };
  } else if (ramp > 0) {
    // a tenth of the rate, then a quarter, a half and all of it, a third of the ramp each, and the duration at all of it
    const third = `${Math.ceil(ramp / 3)}s`;
    scenarios.write = {
      executor: 'ramping-arrival-rate', exec: 'push', startRate: Math.max(1, Math.round(rate / 10)), timeUnit: '1s', startTime, preAllocatedVUs: vus, maxVUs: vus,
      stages: [
        { duration: third, target: Math.round(rate / 4) },
        { duration: third, target: Math.round(rate / 2) },
        { duration: third, target: rate },
        { duration, target: rate },
      ],
    };
  } else {
    scenarios.write = { executor: 'constant-arrival-rate', exec: 'push', rate, timeUnit: '1s', duration, startTime, preAllocatedVUs: vus, maxVUs: vus };
  }
}

export const options = {
  scenarios,
  discardResponseBodies: true,
  thresholds: {
    // a push the gateway does not take is a failed test
    'http_req_failed{scenario:write}': ['rate==0'],
    'http_req_failed{scenario:seed}': ['rate==0'],
    // no limits: these only put the latency of each kind of request in the summary
    'http_req_duration{scenario:write}': [],
    'http_req_duration{scenario:seed}': [],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const lineBytes = new Counter('cowboyload_bytes');
const metaBytes = new Counter('cowboyload_meta_bytes');
const lineCount = new Counter('cowboyload_lines');
const streamCount = new Counter('cowboyload_streams');
const tenantTag = { name: 'push' };

export function setup() {
  const res = http.get(`${host}/ready`);
  if (res.status !== 200) fail(`the gateway at ${host} is not ready (status ${res.status}): is the cluster up?`);
  console.log(`pod ${pod} of ${pods}: ${gen.ownedStreams()} streams, mean push ${Math.round(gen.meanRequestBytes() / 1024)} KiB of lines, ${rate} pushes a second for ${mbps} MB/s, seeding ${seedRequests} requests, given ${seedSeconds} s`);
}

function send(r) {
  const res = http.post(`${host}/loki/api/v1/push`, r.body, {
    headers: { 'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy', 'X-Scope-OrgID': r.tenant },
    tags: tenantTag,
  });
  check(res, {
    'push is 204': (x) => {
      if (x.status !== 204) console.log(`push: ${x.status} ${x.body}`);
      return x.status === 204;
    },
  });
  if (res.status === 204) {
    lineBytes.add(r.bytes);
    metaBytes.add(r.metaBytes);
    lineCount.add(r.lines);
    streamCount.add(r.streams);
  }
}

export function push() {
  send(gen.next());
}

export function seed() {
  const r = gen.seed();
  if (r !== null) send(r);
}
