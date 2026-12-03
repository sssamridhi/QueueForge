// QueueForge load test: submit jobs at a fixed rate, wait for each to finish.
//
//   docker compose up -d --build --wait
//   docker compose run --rm k6                          # 20 jobs/s for 60 s
//   docker compose run --rm -e RATE=50 -e DURATION=2m k6   # heavier
//
// Each iteration POSTs one `echo` job (with an Idempotency-Key), then polls
// GET /jobs/{id} until the job is terminal. The arrival rate is constant
// (open model): if the stack falls behind, k6 starts more virtual users rather
// than slowing down, and iterations it cannot start are counted as dropped.
//
// Pass/fail (thresholds, k6 exits non-zero on failure):
//   job_succeeded       every submitted job reached SUCCEEDED       rate == 1
//   dropped_iterations  every planned submission happened           count == 0
//   submit_duration     POST /jobs latency, p95 < SUBMIT_P95_MS     (default 500 ms)
//   job_latency         saved to finished, p95 < JOB_P95_MS         (default 2000 ms)
//
// job_latency is the job's finished_at minus its created_at, both written by
// the database clock: exact, whatever the polling interval. end_to_end is what
// the client saw (POST sent to SUCCEEDED read), so it also holds the HTTP round
// trips and up to one POLL_INTERVAL of polling delay; it has no threshold.
//
// Options, all environment variables: BASE_URL, RATE (jobs/s), DURATION,
// POLL_INTERVAL (s), JOB_TIMEOUT (s), SUBMIT_P95_MS, JOB_P95_MS, JOB_TYPE,
// PAYLOAD (JSON).

import http from 'k6/http';
import { check, fail, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter, Rate, Trend } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://localhost:8000').replace(/\/$/, '');
const RATE = Number(__ENV.RATE || 20);
const DURATION = __ENV.DURATION || '60s';
// Polling is most of the API's load: each poll costs about half a submit.
const POLL_INTERVAL = Number(__ENV.POLL_INTERVAL || 0.5);
const JOB_TIMEOUT = Number(__ENV.JOB_TIMEOUT || 60);
const JOB_TYPE = __ENV.JOB_TYPE || 'echo';
const PAYLOAD = JSON.parse(__ENV.PAYLOAD || '{"message": "hello from k6"}');
// Unique per run, so idempotency keys never collide with an earlier run's jobs.
const RUN = __ENV.RUN_ID || `${Date.now().toString(36)}-${Math.floor(Math.random() * 1e6)}`;
const TERMINAL = new Set(['SUCCEEDED', 'FAILED', 'DEAD_LETTERED']);

const submitDuration = new Trend('submit_duration', true);
const jobLatency = new Trend('job_latency', true);
const endToEnd = new Trend('end_to_end', true);
const jobSucceeded = new Rate('job_succeeded');
const jobsSubmitted = new Counter('jobs_submitted');
const jobsNotSucceeded = new Counter('jobs_not_succeeded');

export const options = {
  scenarios: {
    submit_and_wait: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      // Each iteration lives for the job's whole lifetime, so concurrency is
      // roughly RATE x end-to-end seconds. Start with headroom, allow plenty.
      preAllocatedVUs: Math.max(10, RATE * 2),
      maxVUs: Math.max(100, RATE * 20),
      // Let iterations started near the end finish waiting for their jobs.
      gracefulStop: `${JOB_TIMEOUT + 10}s`,
    },
  },
  thresholds: {
    job_succeeded: ['rate==1'],
    dropped_iterations: ['count==0'],
    'http_req_failed{name:submit}': ['rate==0'],
    submit_duration: [`p(95)<${Number(__ENV.SUBMIT_P95_MS || 500)}`],
    job_latency: [`p(95)<${Number(__ENV.JOB_P95_MS || 2000)}`],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

// Milliseconds since the epoch, keeping the microseconds the API sends
// ("2026-01-01T12:00:00.123456Z"): Date.parse is only specified for three digits.
function epochMillis(iso) {
  const m = /^(.+T\d\d:\d\d:\d\d)(\.\d+)?(Z|[+-]\d\d:\d\d)$/.exec(iso);
  if (!m) {
    return NaN;
  }
  return Date.parse(m[1] + m[3]) + (m[2] ? Number(m[2]) * 1000 : 0);
}

export function setup() {
  const res = http.get(`${BASE_URL}/health`);
  if (res.status !== 200 || res.json('status') !== 'ok') {
    fail(`QueueForge at ${BASE_URL} is not healthy: HTTP ${res.status} ${res.body}`);
  }
  console.log(`run ${RUN}: ${RATE} ${JOB_TYPE} jobs/s for ${DURATION} against ${BASE_URL}`);
}

export default function () {
  const n = exec.scenario.iterationInTest;
  const started = Date.now();
  const res = http.post(
    `${BASE_URL}/jobs`,
    JSON.stringify({ job_type: JOB_TYPE, payload: { ...PAYLOAD, k6_run: RUN, n } }),
    {
      headers: { 'Content-Type': 'application/json', 'Idempotency-Key': `k6-${RUN}-${n}` },
      tags: { name: 'submit' },
    },
  );
  submitDuration.add(res.timings.duration);
  if (!check(res, { 'submit: 202 Accepted': (r) => r.status === 202 })) {
    jobSucceeded.add(false);
    jobsNotSucceeded.add(1);
    return;
  }
  jobsSubmitted.add(1);

  const id = res.json('id');
  let job = res.json();
  const deadline = started + JOB_TIMEOUT * 1000;
  while (!TERMINAL.has(job.status) && Date.now() < deadline) {
    sleep(POLL_INTERVAL);
    const poll = http.get(`${BASE_URL}/jobs/${id}`, { tags: { name: 'poll' } });
    if (poll.status === 200) {
      job = poll.json();
    }
  }

  const status = job.status;
  const succeeded = status === 'SUCCEEDED';
  check(status, { 'job: SUCCEEDED': (s) => s === 'SUCCEEDED' });
  jobSucceeded.add(succeeded);
  if (succeeded) {
    endToEnd.add(Date.now() - started);
    jobLatency.add(epochMillis(job.finished_at) - epochMillis(job.created_at));
  } else {
    jobsNotSucceeded.add(1);
    console.warn(`job ${id} ended ${status} (n=${n})`);
  }
}
