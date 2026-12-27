# PRD — Container Management System

Dec 9, 2026 · Pebble

> Markdown export of the original PDF. Where the build departs from this text, the reason is in
> [`docs/adr/`](adr/) and the list is in [`docs/PLAN.md`](PLAN.md).

## Overview

The Container Management System (CMS) is a Go microservices platform that provisions, monitors and manages Docker containers through the Docker Engine API. Multi-step operations run as Sagas over Kafka, so a failure halfway through rolls back cleanly. Prometheus, Grafana and the ELK stack make every container, request and workflow observable, and an uptime/SLA report is computed for each container automatically.

This PRD is written to be handed to Claude Code. Each section is a spec it can implement and test against.

### Goals

1. **Lifecycle management:** create, start, stop, restart, delete and inspect containers through one REST API, with per-user resource quotas.
2. **Consistency across services:** quota, container and catalog state never drift apart. Multi-service workflows use an orchestrated Saga with compensating actions.
3. **Full observability:** metrics, centralized logs and a correlation ID that ties together everything one request touched.
4. **Uptime and SLA:** each container has a measured uptime percentage, an SLA target and a breach alert.
5. **Portfolio quality:** clean architecture, tests, one-command local startup and a README that shows the design decisions.

### Non-goals

- Replacing Kubernetes or Docker Swarm. CMS manages containers on one or a few Docker hosts, with no scheduler across a cluster.
- Multi-tenant isolation strong enough for untrusted workloads.
- A web UI in the first version. The REST API, Swagger page and Grafana are the interfaces.

## Users and use cases

There are two roles. A **developer** runs their own containers within a quota. An **operator** manages quotas, watches the whole fleet and owns SLA reports.

| ID | Actor | Use case | Outcome |
|---|---|---|---|
| UC-1 | Developer | Create a container from an image with ports, env vars, CPU/memory limits and an optional health check | Container is RUNNING, or the request fails and nothing is left behind |
| UC-2 | Developer | Start, stop or restart a container | State changes, and an event is recorded |
| UC-3 | Developer | Delete a container | Container removed, quota released |
| UC-4 | Developer | List and inspect containers, with live CPU/memory stats | Current state plus recent metrics |
| UC-5 | Developer | Tail a container's logs | Last N lines, or a stream |
| UC-6 | Developer | Read uptime and SLA for a container over a window | Uptime %, SLA target, met or breached |
| UC-7 | Operator | Set a user's quota (containers, CPU, memory) | Future reservations respect it |
| UC-8 | Operator | Inspect a workflow (saga) by ID: steps, status, errors | Full saga history |
| UC-9 | Operator | See dashboards and get SLA-breach alerts | Grafana dashboards and Alertmanager alerts |

## Architecture

Five Go services sit behind one gateway. Reads and simple actions travel over gRPC. Workflows that touch several services go through the orchestrator as Kafka commands and replies. Only `container-service` can reach the Docker socket.

```mermaid
flowchart TD
  C[Developer / operator] -->|REST /v1| GW[API Gateway<br/>API-key auth · rate limit · request_id · OpenAPI]
  GW -->|gRPC| US[user-service<br/>API keys, quotas, reserve / release<br/>DB: users]
  GW --> OR[orchestrator<br/>runs sagas, persists state, compensates<br/>DB: orchestrator]
  GW --> MS[monitor-service<br/>probes every 15 s, uptime and SLA<br/>DB: monitor]
  GW --> CS[container-service<br/>only Docker API user, catalog, reconciler<br/>DB: containers]
  CS -->|Engine API| D[Docker Engine<br/>docker.sock]
  US <--> K[Kafka topics<br/>commands, replies, events · outbox relay in, idempotent consumers out]
  OR <--> K
  MS <--> K
  CS <--> K
  GW -.-> O[Observability: every service exposes /metrics + JSON logs<br/>Prometheus + Alertmanager · Grafana · Filebeat → Logstash → Elasticsearch → Kibana]
```

Each service owns its own Postgres database and exposes `/metrics`. Logs go to stdout as JSON and are shipped to ELK.

## Functional requirements

Each requirement has an ID so code, tests and commits can refer to it (for example `FR-CS-03`).

### API Gateway (`gateway`)

- **FR-GW-01** Expose the public REST API (section *API contracts*) and serve an OpenAPI 3 spec plus a Swagger UI at `/docs`.
- **FR-GW-02** Authenticate every request with an API key (`X-API-Key`), checked against `user-service` over gRPC and cached for 60 s.
- **FR-GW-03** Make a `request_id` (UUID v7) for each request, return it in the `X-Request-ID` header and pass it on in gRPC metadata and Kafka headers.
- **FR-GW-04** Workflow operations (create, delete) return `202 Accepted` with a `saga_id` and a `Location` to poll. Reads and simple actions (start, stop) are synchronous.
- **FR-GW-05** Rate-limit each API key with a token bucket (default 20 req/s, burst 40) and return `429` with `Retry-After`.
- **FR-GW-06** Accept an `Idempotency-Key` header on POST. Within 24 h, a repeat returns the first response and does not start a new saga.

### User & Quota Service (`user-service`)

- **FR-US-01** Manage users and API keys. Store keys as SHA-256 hashes and show the plaintext once, at creation.
- **FR-US-02** Keep a quota per user: max containers, total CPU (millicores), total memory (MiB).
- **FR-US-03** Handle `ReserveQuota` and `ReleaseQuota` commands from Kafka. A reservation is held under its `saga_id`, so a second identical command has no further effect.
- **FR-US-04** Reject a reservation that would exceed the quota with the reason `QUOTA_EXCEEDED`.
- **FR-US-05** Let an operator read and update quotas (`PUT /v1/admin/users/{id}/quota`).

### Saga Orchestrator (`orchestrator`)

- **FR-OR-01** Run the `CreateContainer` and `DeleteContainer` sagas as defined in section *Saga workflows*.
- **FR-OR-02** Save saga state and each step's history to Postgres before sending the next command. A restarted orchestrator resumes in-flight sagas from that state.
- **FR-OR-03** Give every step a timeout (default 30 s, 300 s for image pull). A timed-out step counts as failed and starts compensation.
- **FR-OR-04** Retry compensations with exponential backoff (1 s up to 60 s, at most 10 attempts). If they all fail, mark the saga `FAILED_NEEDS_ATTENTION` and emit an alert metric.
- **FR-OR-05** Expose saga history: `GET /v1/sagas/{id}` through the gateway.

### Container Service (`container-service`)

- **FR-CS-01** This is the only service that talks to the Docker Engine API, through the official Go SDK and the Docker socket.
- **FR-CS-02** Handle the commands `PullImage`, `CreateContainer`, `StartContainer`, `StopContainer` and `RemoveContainer`, each idempotent on `(saga_id, step)`.
- **FR-CS-03** Apply CPU and memory limits, port bindings, env vars, a restart policy and the labels `cms.owner`, `cms.container_id` and `cms.saga_id` to each container.
- **FR-CS-04** Own the container catalog (Postgres) and keep its state machine: `PENDING → CREATING → RUNNING ⇄ STOPPED → DELETING → DELETED`, plus `FAILED`.
- **FR-CS-05** Subscribe to the Docker events stream (`start`, `die`, `oom`, `health_status`) and publish them to `container.events`.
- **FR-CS-06** Every 60 s, reconcile the catalog with `docker ps -a` filtered by the `cms.*` labels. Report containers that drift or are orphaned, and never delete one without a saga.
- **FR-CS-07** Serve synchronous reads and actions over gRPC: get, list, start, stop, restart, stats and logs (tail and stream).

### Monitor Service (`monitor-service`)

- **FR-MS-01** Probe each RUNNING container every 15 s (configurable): Docker health status if one is defined, otherwise an HTTP GET to the declared health path, otherwise running/not-running.
- **FR-MS-02** Store one probe result per container per interval: `up`, `down`, or `excluded` while the user has stopped it on purpose.
- **FR-MS-03** Compute uptime % and SLA status over any window (see *Observability*). Expose it in the API and as Prometheus gauges.
- **FR-MS-04** Consume `container.events` to react to `die`/`oom` immediately, without waiting for the next probe.
- **FR-MS-05** Export per-container metrics: CPU %, memory bytes, restart count and probe latency.

## Saga workflows

CMS uses **orchestration**, not choreography. One service, `orchestrator`, owns each workflow: it sends a command on Kafka, waits for the reply, then decides the next step or a compensation. With the whole workflow in one place, it is easier to reason about, test and show in an interview.

### CreateContainer

It runs steps 1–4 in order. If step *n* fails or times out, it runs the compensations of steps *n−1 … 1*, in reverse order.

| # | Step | Participant | Command → reply | Compensation |
|---|---|---|---|---|
| 1 | Reserve quota | user-service | `ReserveQuota` → `QuotaReserved` / `QuotaRejected` | `ReleaseQuota` |
| 2 | Pull image | container-service | `PullImage` → `ImagePulled` / `ImagePullFailed` | none (a cached image is harmless) |
| 3 | Create container | container-service | `CreateContainer` → `ContainerCreated` / `ContainerCreateFailed` | `RemoveContainer` (force) |
| 4 | Start container | container-service | `StartContainer` → `ContainerStarted` / `ContainerStartFailed` | `StopContainer` |
| 5 | Register monitoring | monitor-service | `container.events` `started` (event, no reply needed) | none |

### DeleteContainer

| # | Step | Participant | Command → reply | Compensation |
|---|---|---|---|---|
| 1 | Mark deleting | container-service | `MarkDeleting` → `Marked` | `RestoreState` |
| 2 | Stop and remove | container-service | `RemoveContainer` → `ContainerRemoved` | none: forward-only. Retried until it succeeds |
| 3 | Release quota | user-service | `ReleaseQuota` → `QuotaReleased` | none: forward-only |

Once step 2 succeeds, there is no going back. The remaining steps are retried, never compensated.

### Saga states

`STARTED → RUNNING_STEP(n) → COMPLETED`, or on failure `COMPENSATING → COMPENSATED`. If compensation itself keeps failing, the state is `FAILED_NEEDS_ATTENTION`. Each change appends a row to `saga_steps`, with the command, the reply, the error and timestamps.

### Reliability rules (all services)

- **Transactional outbox:** a service never publishes to Kafka directly from a handler. It writes the message to an `outbox` table in the same DB transaction as its state change, and a relay publishes it and marks it sent. This removes the "DB updated but message lost" failure.
- **Idempotent consumers:** before handling a message, insert its `message_id` into `processed_messages`. A unique-key conflict means a duplicate: skip it, but re-send the stored reply.
- **At-least-once delivery:** commit the Kafka offset only after the DB transaction commits.
- **Ordering:** key commands and events by `container_id`, so all messages for one container land on one partition, in order.
- **Dead letters:** after 5 failed handling attempts, a message goes to `<topic>.dlq` with the error attached.

## Data model

Each service owns its own database: no service reads another's tables. Locally, one Postgres instance holds four databases (`users`, `orchestrator`, `containers`, `monitor`). Every service that publishes events also has the shared `outbox` and `processed_messages` tables.

### user-service

```sql
CREATE TABLE users (
  id UUID PRIMARY KEY, email TEXT UNIQUE NOT NULL, role TEXT NOT NULL CHECK (role IN ('developer','operator')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE api_keys (
  id UUID PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id), key_hash BYTEA UNIQUE NOT NULL,
  prefix TEXT NOT NULL, revoked_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE quotas (
  user_id UUID PRIMARY KEY REFERENCES users(id),
  max_containers INT NOT NULL, max_cpu_millis INT NOT NULL, max_memory_mib INT NOT NULL);
CREATE TABLE reservations (
  saga_id UUID PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id),
  cpu_millis INT NOT NULL, memory_mib INT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('held','released')), created_at TIMESTAMPTZ NOT NULL DEFAULT now());
```

Usage = the sum of `held` reservations. Lock the user's quota row with `SELECT … FOR UPDATE` while checking it, so two concurrent sagas cannot both pass.

### orchestrator

```sql
CREATE TABLE sagas (
  id UUID PRIMARY KEY, type TEXT NOT NULL, status TEXT NOT NULL, current_step INT NOT NULL DEFAULT 0,
  payload JSONB NOT NULL, error TEXT, container_id UUID, user_id UUID NOT NULL,
  deadline_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE saga_steps (
  id BIGSERIAL PRIMARY KEY, saga_id UUID NOT NULL REFERENCES sagas(id), step INT NOT NULL,
  name TEXT NOT NULL, direction TEXT NOT NULL CHECK (direction IN ('forward','compensate')),
  status TEXT NOT NULL, command JSONB, reply JSONB, error TEXT, attempt INT NOT NULL DEFAULT 1,
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ);
CREATE INDEX ON sagas (status, deadline_at);  -- timeout scanner
```

### container-service

```sql
CREATE TABLE containers (
  id UUID PRIMARY KEY, owner_id UUID NOT NULL, name TEXT NOT NULL, image TEXT NOT NULL,
  docker_id TEXT UNIQUE, state TEXT NOT NULL, cpu_millis INT NOT NULL, memory_mib INT NOT NULL,
  ports JSONB NOT NULL DEFAULT '[]', env JSONB NOT NULL DEFAULT '{}', health_path TEXT,
  restart_policy TEXT NOT NULL DEFAULT 'unless-stopped', sla_target NUMERIC(6,3) NOT NULL DEFAULT 99.5,
  created_saga_id UUID, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (owner_id, name));
CREATE TABLE container_events (
  id BIGSERIAL PRIMARY KEY, container_id UUID NOT NULL REFERENCES containers(id),
  type TEXT NOT NULL, detail JSONB, occurred_at TIMESTAMPTZ NOT NULL);
```

### monitor-service

```sql
CREATE TABLE probes (
  container_id UUID NOT NULL, probed_at TIMESTAMPTZ NOT NULL,
  result TEXT NOT NULL CHECK (result IN ('up','down','excluded')), latency_ms INT, reason TEXT,
  PRIMARY KEY (container_id, probed_at));
CREATE TABLE uptime_daily (  -- rolled up nightly, kept 400 days
  container_id UUID NOT NULL, day DATE NOT NULL, up INT NOT NULL, down INT NOT NULL, excluded INT NOT NULL,
  PRIMARY KEY (container_id, day));
```

Raw `probes` are kept for 14 days. Older windows are answered from `uptime_daily`. Optional upgrade: move `probes` to ClickHouse once there are more than about 1,000 containers.

### Shared tables (every publishing or consuming service)

```sql
CREATE TABLE outbox (
  id UUID PRIMARY KEY, topic TEXT NOT NULL, key TEXT NOT NULL, payload JSONB NOT NULL, headers JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(), published_at TIMESTAMPTZ);
CREATE INDEX ON outbox (created_at) WHERE published_at IS NULL;
CREATE TABLE processed_messages (
  message_id UUID PRIMARY KEY, reply JSONB, processed_at TIMESTAMPTZ NOT NULL DEFAULT now());
```

## API contracts and Kafka topics

Clients use REST, through the gateway. Services talk to each other synchronously over gRPC (protos in `api/proto/`) and asynchronously over Kafka. Errors use RFC 9457 problem JSON: `{type, title, status, detail, request_id}`.

### Public REST API (gateway, prefix `/v1`)

| Method | Path | Behaviour | Success |
|---|---|---|---|
| POST | `/containers` | Start the CreateContainer saga | `202` + `{container_id, saga_id}` |
| GET | `/containers` | List mine (`?state=&page_size=&page_token=`) | `200` |
| GET | `/containers/{id}` | Details + latest stats | `200` |
| POST | `/containers/{id}/start` | Start (sync, gRPC) | `200` |
| POST | `/containers/{id}/stop` | Stop with `?timeout=10` (sync) | `200` |
| POST | `/containers/{id}/restart` | Restart (sync) | `200` |
| DELETE | `/containers/{id}` | Start the DeleteContainer saga | `202` + `{saga_id}` |
| GET | `/containers/{id}/logs` | `?tail=200&follow=true` (follow uses SSE) | `200` |
| GET | `/containers/{id}/stats` | Live CPU %, memory, network I/O | `200` |
| GET | `/containers/{id}/uptime` | `?from=&to=` → uptime %, SLA target, met/breached | `200` |
| GET | `/sagas/{id}` | Saga status + steps | `200` |
| GET | `/me/quota` | Quota + current usage | `200` |
| PUT | `/admin/users/{id}/quota` | Operator only | `200` |
| GET | `/healthz`, `/readyz` | Liveness / readiness (no auth) | `200` |

Create request body:

```json
{
  "name": "web-1",
  "image": "nginx:1.27",
  "cpu_millis": 500,
  "memory_mib": 256,
  "ports": [{"container": 80, "host": 0, "protocol": "tcp"}],
  "env": {"APP_ENV": "dev"},
  "health_path": "/",
  "restart_policy": "unless-stopped",
  "sla_target": 99.5
}
```

`host: 0` means "pick a free host port". The chosen port is returned in the container details.

### Kafka topics

| Topic | Producer | Consumer | Key | Messages |
|---|---|---|---|---|
| `quota.commands` | orchestrator | user-service | user_id | ReserveQuota, ReleaseQuota |
| `quota.replies` | user-service | orchestrator | saga_id | QuotaReserved, QuotaRejected, QuotaReleased |
| `container.commands` | orchestrator | container-service | container_id | PullImage, CreateContainer, StartContainer, StopContainer, RemoveContainer, MarkDeleting, RestoreState |
| `container.replies` | container-service | orchestrator | saga_id | …Succeeded / …Failed for each command |
| `container.events` | container-service | monitor-service (+ any) | container_id | created, started, stopped, died, oom, health_changed, removed, drift_detected |
| `*.dlq` | any consumer | operator tooling | original key | the failed message + error |

Run 6 partitions per topic locally, with replication factor 1 locally and 3 in any shared environment.

### Message envelope

Every Kafka message uses this envelope. Payloads are JSON, and the schemas live in `pkg/contracts` as Go structs with a `Version` field.

```json
{
  "message_id": "0192f6c4-…",
  "type": "CreateContainer",
  "version": 1,
  "saga_id": "0192f6c3-…",
  "step": 3,
  "occurred_at": "2026-12-09T14:00:00Z",
  "payload": { }
}
```

Kafka headers carry `request_id`, `traceparent` (W3C) and `reply_to`.

## Observability and SLA

Observability has three pillars plus the SLA engine. Metrics go to Prometheus and Grafana, logs to ELK, and traces are optional (OpenTelemetry → Jaeger). One shared package, `pkg/observability`, wires all of it up, so every service gets it the same way.

### Metrics (Prometheus)

Every service exposes `/metrics` on a separate admin port (`:9100`+).

| Metric | Type | Labels | Source |
|---|---|---|---|
| `http_requests_total`, `http_request_duration_seconds` | counter, histogram | service, route, method, code | gateway |
| `grpc_server_handled_total`, `grpc_server_handling_seconds` | counter, histogram | service, method, code | all gRPC servers |
| `kafka_messages_consumed_total`, `kafka_handle_duration_seconds` | counter, histogram | topic, type, outcome | all consumers |
| `outbox_pending_messages` | gauge | service | all publishers |
| `saga_started_total`, `saga_finished_total` | counter | type, outcome | orchestrator |
| `saga_duration_seconds` | histogram | type, outcome | orchestrator |
| `saga_in_flight` | gauge | type | orchestrator |
| `cms_container_state` | gauge (0/1) | container_id, owner, state | container-service |
| `cms_container_cpu_percent`, `cms_container_memory_bytes` | gauge | container_id, owner | monitor-service |
| `cms_container_restarts_total` | counter | container_id | monitor-service |
| `cms_container_uptime_ratio` | gauge | container_id, window (1h, 24h, 30d) | monitor-service |
| `cms_container_sla_breached` | gauge (0/1) | container_id | monitor-service |

Kafka consumer lag comes from `kafka-exporter`. Host and Docker metrics come from `node-exporter` and `cAdvisor`.

### Dashboards (Grafana, provisioned from `deploy/grafana/`)

1. **Platform overview:** request rate, error rate, p95 latency per service, outbox backlog, Kafka lag.
2. **Sagas:** started vs. completed vs. compensated, duration p50/p95, in-flight, `FAILED_NEEDS_ATTENTION` count.
3. **Containers:** state counts, CPU/memory per container, restarts, top-10 consumers.
4. **SLA:** uptime per container over 24h/30d, a breach table and a probe-latency heatmap.

### Alerts (Prometheus rules → Alertmanager)

- `SLABreached`: `cms_container_sla_breached == 1` for 5 min.
- `SagaStuck`: `saga_in_flight > 0` and no saga has finished in 10 min.
- `SagaNeedsAttention`: an increase in `FAILED_NEEDS_ATTENTION`.
- `OutboxBacklog`: `outbox_pending_messages > 100` for 5 min.
- `ContainerCrashLoop`: more than 3 restarts in 10 min.

### Logs (ELK)

- Use `log/slog` with a JSON handler on stdout. Required fields on every line: `ts`, `level`, `service`, `msg`, `request_id`, plus `saga_id`, `container_id` and `trace_id` when known.
- Filebeat (Docker autodiscover) → Logstash (parse JSON, add `env`) → Elasticsearch index `cms-logs-YYYY.MM.DD` → Kibana. An ILM policy deletes indices after 14 days.
- Kibana saved searches: by `saga_id` (the whole workflow across services) and by `level:error`.
- Never log API keys, env-var values or request bodies. Mask them in middleware.

### Uptime and SLA calculation

Uptime over a window *W* counts only the probes where the container was supposed to be running. Probes marked `excluded`, where the user stopped the container on purpose, count neither for nor against it.

$$\text{uptime}(W) = \frac{N_{\text{up}}(W)}{N_{\text{up}}(W) + N_{\text{down}}(W)} \times 100\%$$

- **Downtime** in minutes = `N_down × probe_interval`. It is reported next to the percentage, because "99.5%" means 3 h 36 min a month.
- **SLA status:** `met` if uptime ≥ `sla_target`, otherwise `breached`. Also report the **error budget** left = allowed downtime − actual downtime for the calendar month.
- **Edge cases:** a window with no up/down probes returns `null` (no data), not 100%. A `die` or `oom` event marks the container `down` right away, until the next successful probe.
- **Report endpoint** `/v1/containers/{id}/uptime` returns `{uptime_percent, downtime_minutes, sla_target, status, error_budget_minutes, samples}`.

## Non-functional requirements

These targets are for a single Docker host running the local stack on a typical laptop (8 cores, 16 GB). They are deliberately modest, and every one of them can be checked with the load test in Phase 6.

| ID | Area | Requirement |
|---|---|---|
| NFR-01 | Latency | Synchronous API reads: p95 < 100 ms at 200 req/s |
| NFR-02 | Latency | CreateContainer saga with the image already cached: p95 < 3 s from request to RUNNING |
| NFR-03 | Throughput | 50 concurrent CreateContainer sagas complete with no quota overshoot and no orphaned containers |
| NFR-04 | Scale | 500 managed containers per host. Probe loop finishes each 15 s cycle in < 5 s |
| NFR-05 | Resilience | Kill any one service in the middle of a saga. After restart, every saga ends `COMPLETED` or `COMPENSATED` within 2 min |
| NFR-06 | Resilience | Kafka down for 60 s: no lost commands (the outbox holds them), and the backlog drains after recovery |
| NFR-07 | Consistency | Reconciler finds 100% of drift that was injected by hand (a container removed outside CMS) within 2 cycles |
| NFR-08 | Security | Only `container-service` mounts `/var/run/docker.sock`. Containers run with `no-new-privileges` and without `--privileged` |
| NFR-09 | Security | API keys hashed at rest. Secrets come from env/files, never from git. `gosec` and `govulncheck` clean in CI |
| NFR-10 | Operability | `make up` starts the whole stack (services + Kafka + Postgres + Prometheus + Grafana + ELK) in < 3 min |
| NFR-11 | Shutdown | Graceful shutdown on SIGTERM: stop consuming, finish in-flight handlers (max 20 s), flush the outbox, close connections |
| NFR-12 | Quality | Unit test coverage ≥ 70% on `internal/*/domain` and `internal/*/app`. `golangci-lint` clean |

## Tech stack and repo layout

The code lives in one Go monorepo with one module. Each service has a thin `cmd/` entrypoint and a hexagonal `internal/` package: domain logic, then application use-cases, then adapters for HTTP, gRPC, Kafka, Postgres and Docker.

### Stack

| Concern | Choice | Why |
|---|---|---|
| Language | Go (latest stable) | The project's stated stack |
| HTTP router | `go-chi/chi` | Small, idiomatic, works with `net/http` |
| RPC | gRPC + `buf` for proto generation | Typed service-to-service calls |
| Kafka client | `twmb/franz-go` | Pure Go, consumer groups, manual offset commits |
| Postgres | `jackc/pgx` v5 + `sqlc` + `golang-migrate` | Type-safe SQL with no ORM |
| Docker | Official Docker Engine Go SDK (moby client) | Create/start/stop, events stream, stats, logs |
| Config | Env vars via `caarlos0/env`, with `.env.example` committed | 12-factor |
| Logging | `log/slog` JSON | Standard library, structured |
| Metrics / traces | `prometheus/client_golang`, OpenTelemetry SDK (optional) | |
| Tests | `testing` + `testify`, `testcontainers-go` (Postgres, Kafka) | Real dependencies in integration tests |
| Local infra | Docker Compose: Kafka (KRaft, `apache/kafka` image), Postgres 17, Prometheus, Alertmanager, Grafana, Elasticsearch/Logstash/Kibana 8, Filebeat, cAdvisor, kafka-exporter | One `make up` |
| CI | GitHub Actions: lint, unit, integration, build images | |

### Layout

```text
cms/
├── cmd/{gateway,user-service,orchestrator,container-service,monitor-service}/main.go
├── internal/
│   ├── gateway/        # http handlers, auth + rate-limit middleware, grpc clients
│   ├── user/           # domain (quota), app, adapters (pg, kafka, grpc)
│   ├── orchestrator/   # saga definitions, engine, timeout scanner, pg store
│   ├── container/      # domain (state machine), docker adapter, reconciler, events
│   └── monitor/        # prober, uptime calculator, rollup job
├── pkg/
│   ├── contracts/      # message envelope + command/event structs (shared)
│   ├── kafkax/         # producer, consumer group, retry, DLQ
│   ├── outbox/         # outbox writer + relay
│   ├── idempotency/    # processed_messages helper
│   ├── observability/  # slog, prometheus, otel, request_id middleware
│   └── config/
├── api/{openapi.yaml, proto/}   # user.proto, container.proto, monitor.proto
├── migrations/{users,orchestrator,containers,monitor}/
├── deploy/{docker-compose.yml, prometheus/, alertmanager/, grafana/, elk/}
├── test/{e2e/, load/}           # black-box tests against `make up`; k6 scripts
├── docs/ (PRD.md, ADRs, architecture.png)
├── CLAUDE.md  Makefile  README.md
```

### Conventions

- `context.Context` is the first argument everywhere. No goroutine is started without a way to cancel it, and no `panic` is used for control flow.
- Errors are wrapped with `%w`. Domain errors are typed (`ErrQuotaExceeded`), and handlers map them to HTTP and gRPC codes.
- Interfaces are declared where they are consumed, not where they are implemented.
- Each service's domain package has no imports from adapters. This is checked by `depguard` in `golangci-lint`.
- Commit messages are Conventional Commits that reference the requirement ID (`feat(orchestrator): add timeout scanner [FR-OR-03]`).

## Build plan

The build runs in eight phases, each ending in something that runs and is tested. Give Claude Code **one phase per session**. Review the diff, run `make test`, then commit before starting the next. Each phase lists its "done when" check.

1. **Phase 0: Scaffold.** Module, folder layout, Makefile (`up`, `down`, `test`, `test-int`, `lint`, `gen`, `migrate`), Docker Compose with Postgres + Kafka only, `pkg/config`, `pkg/observability` (slog + `/metrics` + `/healthz`), a GitHub Actions lint/test workflow, `CLAUDE.md`.
   - *Done when:* `make up && make lint && make test` pass, and each of the 5 stub services starts and answers `/healthz`.
2. **Phase 1: container-service, on its own.** Docker adapter (pull, create, start, stop, remove, inspect, stats, logs, events), container state machine, Postgres catalog with migrations, gRPC server for synchronous operations, reconciler loop.
   - *Done when:* an integration test creates, starts, stops and removes a real `nginx` container through gRPC, and the state-machine unit tests reject every illegal transition.
3. **Phase 2: gateway + user-service.** Users, API keys, quotas and the quota check with row locking. Gateway with chi, API-key auth, `request_id`, rate limiter, problem-JSON errors, the OpenAPI spec and Swagger UI, and the synchronous container routes proxied to gRPC.
   - *Done when:* `curl` with an API key can list, start and stop containers, and a wrong key gets `401`. A test runs 20 parallel quota reservations against a quota of 10 and exactly 10 succeed.
4. **Phase 3: messaging foundation.** `pkg/contracts` (envelope + all command, reply and event structs), `pkg/kafkax` (producer, consumer group, manual commit, retry, DLQ), `pkg/outbox` (writer + relay), `pkg/idempotency`. Wire `container.events` publishing into container-service.
   - *Done when:* the integration tests (testcontainers) show that a duplicate message is processed once, a message written to the outbox survives a Kafka outage and is delivered after recovery, and a poison message lands in the DLQ.
5. **Phase 4: orchestrator + sagas.** Saga engine (a step definition list and a forward/compensate loop), a Postgres saga store, Kafka command/reply handlers in user-service and container-service, the CreateContainer and DeleteContainer sagas, the timeout scanner, resume-on-startup, `GET /v1/sagas/{id}`. Gateway `POST`/`DELETE` start sagas and honour `Idempotency-Key`.
   - *Done when:* there is a happy-path e2e test, plus failure tests that cover: quota rejected (nothing created), a bad image (quota released), start fails (container removed + quota released), and orchestrator killed mid-saga (it resumes and finishes). Covers NFR-05.
6. **Phase 5: monitor-service + SLA.** Probe scheduler (worker pool), the three probe modes, `probes` storage, reacting to events, the uptime calculator and nightly rollup, the uptime endpoint, the uptime and SLA gauges.
   - *Done when:* unit tests check the uptime formula against fixed probe sets, including the `excluded` and no-data cases, and an e2e test that kills a container sees uptime fall and `cms_container_sla_breached` flip to 1.
7. **Phase 6: full observability + hardening.** Add Prometheus, Alertmanager, Grafana (4 provisioned dashboards), ELK + Filebeat, cAdvisor and kafka-exporter to Compose. Alert rules, log masking, graceful shutdown, k6 load scripts, a chaos script (kill services or Kafka at random).
   - *Done when:* all of NFR-01 to NFR-11 have been measured and recorded in `docs/results.md`, all 4 dashboards show live data, and a Kibana search by `saga_id` shows one saga across 3 services.
8. **Phase 7: portfolio polish.** README (what, why, architecture diagram, how to run, demo GIF), ADRs (orchestration vs. choreography, outbox, Postgres vs. ClickHouse for probes), a `make demo` script that creates containers, breaks one and shows the alert.
   - *Done when:* someone new can clone the repo, run `make up && make demo` and follow the README without asking anything.

## Testing and acceptance

Tests are layered so most of them run in seconds, and the few slow ones prove the distributed behaviour that matters.

| Layer | Scope | Tools | Runs |
|---|---|---|---|
| Unit | Domain logic: state machine, quota maths, saga step transitions, uptime formula | `testing`, `testify`, table-driven tests, fakes for ports | `make test`, every commit |
| Integration | One service + real Postgres/Kafka/Docker | `testcontainers-go`, build tag `integration` | `make test-int`, CI |
| Contract | Producer and consumer agree on message structs and the OpenAPI spec | Golden JSON files in `pkg/contracts/testdata`, `kin-openapi` validation | CI |
| End-to-end | Whole stack through the public API | Go tests in `test/e2e` against `make up` | CI nightly, before release |
| Load | NFR-01 to NFR-04 | k6 scripts in `test/load` | Phase 6, by hand |
| Chaos | NFR-05, NFR-06 | Script that runs `docker kill` / `docker pause` on services and Kafka | Phase 6, by hand |

### Release acceptance checklist

- [ ] Every FR-* has at least one test that names it in its test name or a comment
- [ ] Happy-path create → running → stop → start → delete passes end to end
- [ ] All 4 saga failure scenarios end compensated, with no orphaned containers and quota back to its starting value
- [ ] Orchestrator restart mid-saga recovers (NFR-05)
- [ ] Kafka outage of 60 s loses nothing (NFR-06)
- [ ] 50 concurrent creates against a tight quota never overshoot it (NFR-03)
- [ ] Uptime matches a hand calculation for a scripted up/down sequence, to 0.01%
- [ ] SLA breach alert fires within 5 min of a container going down
- [ ] One `saga_id` search in Kibana returns logs from gateway, orchestrator, user-service and container-service
- [ ] `golangci-lint`, `gosec` and `govulncheck` clean; coverage target met (NFR-12)
- [ ] README walkthrough works on a clean machine

## Working with Claude Code

Export this doc as Markdown to `docs/PRD.md`, put the starter `CLAUDE.md` at the repo root, and run one phase per session. Claude Code reads `CLAUDE.md` at the start of every session, so it should hold the rules that must never be forgotten. The PRD holds the detail.

### Kickoff prompt (paste at the start of each phase)

```text
Read CLAUDE.md and docs/PRD.md. We are doing Phase <N>: <name> from the Build plan.
1. List the requirements (FR/NFR IDs) this phase covers and the files you will create or change.
2. Ask me anything that is ambiguous before writing code.
3. Implement in small steps, running `make test` and `make lint` after each step.
4. Finish when the phase's "Done when" check passes; show me the command output that proves it.
Do not start the next phase.
```

### Review prompt (after each phase)

```text
Review the diff of this phase as a senior Go reviewer. Check: the outbox/idempotency rules,
goroutine leaks and context cancellation, error wrapping, race conditions (run `go test -race`),
SQL locking for quota, and missing tests for the FR IDs in scope. List issues by severity, then fix
the high and medium ones.
```

### Tips

- Use plan mode for Phases 3 and 4. The outbox and the saga engine are where design mistakes cost the most.
- Keep a `docs/adr/` file for each decision Claude Code proposes and you accept. They double as interview material.
- After each phase, ask Claude Code to update `README.md` and the "covered requirements" list in `docs/results.md`.
