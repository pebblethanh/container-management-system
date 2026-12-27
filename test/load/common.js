// Shared by the load tests. Every virtual user acts as its own CMS user, so the
// normal rate limit (20 requests per second and API key) stays in force.
import http from 'k6/http';
import { sleep, fail } from 'k6';

export const base = `http://localhost:${__ENV.GATEWAY_PORT || 8080}/v1`;
export const image = __ENV.IMAGE || 'nginx:1.27-alpine';

export function as(key, tags) {
  return { headers: { 'X-API-Key': key, 'Content-Type': 'application/json' }, tags: tags || { kind: 'other' } };
}

export function newUsers(n, containers) {
  const users = [];
  for (let i = 0; i < n; i++) {
    const r = http.post(`${base}/admin/users`, JSON.stringify({
      email: `load-${Date.now()}-${i}@example.com`,
      quota: { max_containers: containers, max_cpu_millis: 100000, max_memory_mib: 100000 },
    }), as(__ENV.BOOTSTRAP_OPERATOR_API_KEY));
    if (r.status !== 201) fail(`create user: ${r.status} ${r.body}`);
    users.push({ id: r.json('id'), key: r.json('key.api_key') });
  }
  return users;
}

// create starts a container and returns {id, saga, status} once its saga ended.
export function create(key, name) {
  const r = http.post(`${base}/containers`, JSON.stringify({
    name, image, cpu_millis: 50, memory_mib: 32, health_path: '/', ports: [{ container: 80 }],
  }), as(key));
  if (r.status !== 202) return { status: `HTTP ${r.status}` };
  const saga = r.json('saga_id');
  return { id: r.json('container_id'), saga, status: wait(key, saga) };
}

export function wait(key, saga) {
  for (let i = 0; i < 1200; i++) {
    const r = http.get(`${base}/sagas/${saga}`, as(key));
    if (r.status === 200) {
      const s = r.json('status');
      if (s !== 'RUNNING_STEP' && s !== 'COMPENSATING') return s;
    }
    sleep(0.1);
  }
  return 'timeout';
}

export function removeAll(users) {
  for (const u of users) {
    for (const c of http.get(`${base}/containers?page_size=200`, as(u.key)).json('containers')) {
      http.del(`${base}/containers/${c.id}`, null, as(u.key));
    }
  }
}
