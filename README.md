# Container Management System

[![CI](https://github.com/pebblethanh/container-management-system/actions/workflows/ci.yml/badge.svg)](https://github.com/pebblethanh/container-management-system/actions/workflows/ci.yml)
[![Nightly end-to-end](https://github.com/pebblethanh/container-management-system/actions/workflows/nightly-e2e.yml/badge.svg)](https://github.com/pebblethanh/container-management-system/actions/workflows/nightly-e2e.yml)

A small platform for running Docker containers: a REST API and a web page to
create and control them within a quota, workflows that never leave a
half-finished container behind, and measured uptime with alerts, on Discord if
you like, when a container goes down or misses its SLA.

Five Go services, Kafka, Postgres, and a full observability stack, started with
one command.

![Architecture](docs/architecture.svg)

**What is interesting about it**

- **Consistency without distributed transactions.** Creating a container changes
  two databases and Docker. An orchestrated saga does it step by step and undoes
  what it did when a step fails. The tests kill every service in the middle of it.
- **No lost messages, no double effects.** Every message goes through a
  transactional outbox, and every consumer is idempotent. With Kafka gone for a
  minute, requests are still accepted and are carried out afterwards.
- **Uptime with explicit rules.** Probes every 15 s, crashes noticed at once,
  deliberate stops excluded, error budget per month.
- **Measured, not claimed.** Every non-functional requirement was measured. The
  numbers, and the gaps, are in [docs/results.md](docs/results.md).

## Run it

You need Docker with Compose 2.24 or later, `make`, `curl` and `jq`, about 8 GB
of free memory, and these ports free: 3000, 5432, 5601, 8080, 9090, 9093,
9100–9104, 9200, 29092. Everything listens on localhost only.

```bash
make up
```

```bash
make demo
```

The first start downloads several GB of images; after that it takes about a
minute. The demo creates containers, shows a failed request being undone, crashes
a container, and waits for its two alerts: `ContainerDown` after about 80 seconds
and `SLABreached` after about 4 minutes. `FAST=1 make demo` skips the wait.

| | |
|---|---|
| [Web page](#the-web-page) | http://localhost:8080 |
| Swagger UI | http://localhost:8080/docs |
| Dashboards | http://localhost:3000/dashboards |
| [Alerts](#alerts) | http://localhost:9093, rules at http://localhost:9090/alerts |
| Logs | http://localhost:5601/app/discover, *Open* a saved search |

On a smaller machine `make up-core` starts only the services, Kafka and Postgres
(about 1 GB). `make down` stops everything but keeps the data and your
containers; `make clean` deletes both.

![SLA dashboard with one container that crashed](docs/dashboard-sla.png)

## Use it

### The web page

![A running container, and one whose image does not exist: its finished step was undone](docs/web-page.png)

Open http://localhost:8080 and sign in with your API key. `make up` generated one
for the first operator; this prints it:

```bash
grep BOOTSTRAP_OPERATOR_API_KEY .env
```

Create a container from an example, and watch each step. Choose *image that does
not exist* to see a failed request being undone. The page also shows whether a
container is up, its uptime against its target, its use of CPU and memory, and its
last log lines. It is a client of the same API and can do no more than your key
([ADR 0011](docs/adr/0011-web-page.md)).

### The API

Load the key from `.env`:

```bash
source .env
```

Create a container. The answer is `202 Accepted` with a `saga_id`, because the
work goes on in the background:

```bash
curl -s localhost:8080/v1/containers -H "X-API-Key: $BOOTSTRAP_OPERATOR_API_KEY" -H 'Content-Type: application/json' -d '{"name":"web","image":"nginx:1.27-alpine","cpu_millis":250,"memory_mib":128,"ports":[{"container":80}],"health_path":"/","sla_target":99.9}'
```

Follow it (put in the `saga_id`), then look at your containers:

```bash
curl -s localhost:8080/v1/sagas/SAGA_ID -H "X-API-Key: $BOOTSTRAP_OPERATOR_API_KEY" | jq
```

```bash
curl -s localhost:8080/v1/containers -H "X-API-Key: $BOOTSTRAP_OPERATOR_API_KEY" | jq
```

| Method and path | Does |
|---|---|
| `POST /v1/containers` | create; send an `Idempotency-Key` to make retries safe |
| `GET /v1/containers`, `GET /v1/containers/{id}` | list, inspect (with current CPU and memory) |
| `POST /v1/containers/{id}/start`, `/stop`, `/restart` | control |
| `DELETE /v1/containers/{id}` | delete |
| `GET /v1/containers/{id}/logs` | last lines, or a stream with `?follow=true` |
| `GET /v1/containers/{id}/uptime` | uptime, SLA status, error budget |
| `GET /v1/sagas/{id}` | every step of a workflow |
| `GET /v1/me/quota` | your quota and usage |
| `POST /v1/admin/users`, `PUT /v1/admin/users/{id}/quota`, `…/keys` | for operators |

The whole API is described in [api/openapi.yaml](api/openapi.yaml).

## Alerts

| Alert | Fires when | Severity |
|---|---|---|
| `SLABreached` | uptime over 30 days has been below the target for 3 min 30 s | critical |
| `SagaStuck` | workflows are waiting and none has finished for 10 minutes | critical |
| `SagaNeedsAttention` | a workflow could not be undone | critical |
| `ServiceDown` | a CMS service has not answered for a minute | critical |
| `ContainerDown` | a container that should run has failed its probes for a minute | warning |
| `ContainerCrashLoop` | a container came back after a crash more than 3 times in 10 minutes | warning |
| `OutboxBacklog` | more than 100 messages have been unsent for 5 minutes | warning |

A crashed container raises `ContainerDown` after about 80 seconds. `SLABreached`
follows only when its error budget is used up: within 5 minutes for a new
container, after hours for one with a long good record. Containers that you
stopped raise neither.

### Alerts on Discord

![A test alert in a Discord channel](docs/discord-alert.png)

Alerts are always shown at http://localhost:9093. To get them on Discord too:

1. In Discord, open the settings of a channel, then *Integrations*, *Webhooks*,
   *New Webhook*, *Copy Webhook URL*. You need the *Manage Webhooks* permission.
2. Put the URL after `DISCORD_WEBHOOK_URL=` in `.env` (`make env` adds the line if
   it is missing). Treat it like a password: whoever has it can post in the
   channel. Git ignores `.env`.
3. Apply it and send a test message:

```bash
make up
```

```bash
make alert-test
```

Critical alerts are sent within about 10 seconds of firing and repeated every 4
hours while they last. Warnings are collected for 30 seconds, so that many at once
make one message, and repeated every 12 hours. A message also follows when an
alert is over. To stop, empty the setting and run `make up` again.

## How it works

```mermaid
sequenceDiagram
  participant C as Client
  participant G as gateway
  participant O as orchestrator
  participant U as user-service
  participant S as container-service
  C->>G: POST /v1/containers
  G->>O: gRPC StartCreate
  O-->>C: 202, saga_id
  O->>U: ReserveQuota (Kafka)
  U-->>O: QuotaReserved
  O->>S: PullImage, CreateContainer
  S-->>O: ContainerCreated
  O->>S: StartContainer
  S-->>O: ContainerStartFailed
  Note over O: undo, last step first
  O->>S: RemoveContainer
  O->>U: ReleaseQuota
  Note over O: COMPENSATED: nothing is left behind
```

| Service | Owns |
|---|---|
| `gateway` | REST API and web page, API-key check, rate limit, request IDs |
| `user-service` | users, API keys, quotas |
| `orchestrator` | sagas and their history |
| `container-service` | the catalog, and the only access to Docker; compares both every 60 s |
| `monitor-service` | probes, uptime, SLA |

Each service except the gateway has its own database, and all four share a
layout: `domain` (rules, no I/O), `app` (use cases), `adapters` (Postgres, Kafka,
Docker, gRPC). A linter keeps the layers apart. The reasons behind the main
choices are in [docs/adr](docs/adr/README.md); the requirements are in
[docs/PRD.md](docs/PRD.md).

## Develop

You need Go 1.21 or later; it fetches the exact toolchain itself.

| Command | |
|---|---|
| `make test` | unit and contract tests, seconds |
| `make test-int` | each service against real Postgres, Kafka and Docker |
| `make test-e2e` | the running stack through its public API, about a minute |
| `make load`, `make chaos` | performance and failure tests against the running stack |
| `make test-rules` | alert rules and Alertmanager configuration |
| `make lint`, `make sec`, `make cover` | linters, known vulnerabilities, coverage gate |
| `make gen` | regenerate gRPC and SQL code |

`make help` lists the rest. `make up-tracing` adds Jaeger at
http://localhost:16686.

## Troubleshooting

- **A service is not ready**: `make ps`, then `make logs`.
- **New alert rules are missing after an update**: Prometheus reads them when it
  starts, so run `docker restart cms-prometheus-1`.
- **No message on Discord**: `make alert-test` says whether Discord accepted one.
- **Several hundred containers, and suddenly nothing can connect**: every
  container takes entries in the kernel's neighbour (ARP) table, which holds 1024
  by default. `make load` checks this first. Raise it until the next reboot:

  ```bash
  sudo sysctl -w net.ipv4.neigh.default.gc_thresh1=2048 net.ipv4.neigh.default.gc_thresh2=4096 net.ipv4.neigh.default.gc_thresh3=8192
  ```
- **`make sec` cannot reach vuln.go.dev**:
  `make sec VULN_FLAGS='-db https://storage.googleapis.com/go-vulndb'`

## Limits

This is a system for one Docker host and trusted users, not a replacement for
Kubernetes. The local stack has no TLS and Elasticsearch no login, which is why
nothing listens beyond localhost. [ADR 0006](docs/adr/0006-docker-socket.md)
explains who can reach the Docker socket, and what that means.
