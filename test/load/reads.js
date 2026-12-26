// NFR-01: p95 of synchronous reads stays under 100 ms at 200 requests per second.
import http from 'k6/http';
import { check } from 'k6';
import { as, base, create, newUsers, removeAll } from './common.js';

export const options = {
  scenarios: {
    reads: { executor: 'constant-arrival-rate', rate: 200, timeUnit: '1s', duration: __ENV.DURATION || '45s', preAllocatedVUs: 30, maxVUs: 100 },
  },
  thresholds: {
    'http_req_duration{kind:read}': ['p(95)<100'],
    'http_req_failed{kind:read}': ['rate<0.001'],
    dropped_iterations: ['count<10'],
  },
  setupTimeout: '3m',
};

export function setup() {
  const users = newUsers(16, 2);
  for (const u of users) {
    const c = create(u.key, 'read-target');
    if (c.status !== 'COMPLETED') throw new Error(`setup: ${c.status}`);
    u.container = c.id;
    u.saga = c.saga;
  }
  return users;
}

let n = 0;
export default function (users) {
  // Round robin over users, starting at a different one in every VU.
  const u = users[(__VU + n++) % users.length];
  const dice = Math.random();
  let path = `/containers/${u.container}`;
  if (dice < 0.4) path = '/containers';
  else if (dice < 0.5) path = `/sagas/${u.saga}`;
  else if (dice < 0.6) path = `/containers/${u.container}/uptime`;
  const r = http.get(base + path, as(u.key, { kind: 'read' }));
  check(r, { 'is 200': (x) => x.status === 200 });
}

export function teardown(users) { removeAll(users); }
