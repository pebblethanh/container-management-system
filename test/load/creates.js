// NFR-02: with the image cached, 95% of containers run within 3 s of the request.
import { check } from 'k6';
import { Trend } from 'k6/metrics';
import { create, newUsers, removeAll } from './common.js';

const created = new Trend('create_to_running', true);

export const options = {
  scenarios: { creates: { executor: 'per-vu-iterations', vus: 4, iterations: 15, maxDuration: '3m' } },
  thresholds: { create_to_running: ['p(95)<3000'], checks: ['rate==1'] },
};

export function setup() { return newUsers(4, 15); }

export default function (users) {
  const start = Date.now();
  const c = create(users[__VU - 1].key, `c${__ITER}`);
  created.add(Date.now() - start);
  check(c, { completed: (x) => x.status === 'COMPLETED' });
}

export function teardown(users) { removeAll(users); }
