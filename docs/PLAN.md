# CMS — Implementation Plan

> **As built.** This plan was accepted as proposed and carried out in full. Where the
> code differs from the text below, the code and the [ADRs](adr/README.md) are right:
>
> - Go 1.27 instead of the version named here ([ADR 0010](adr/0010-go-version.md)).
> - The chaos tests are Go tests (`test/e2e/chaos_test.go`, `make chaos`), not a shell
>   script: they need the same API client and assertions as the other tests.
> - Tools are installed into `bin/` at versions pinned in the `Makefile`, not through
>   `go tool`, which would add their dependencies to `go.mod`.
> - The linter `contextcheck` is not enabled.
> - `internal/gateway` is one package instead of `http`, `middleware` and `clients`.
> - A step's timeout starts when its command leaves the outbox, not when the step is
>   planned. Otherwise a Kafka outage undid the requests that were waiting for it.
>
> Measurements and the release checklist are in [results.md](results.md).

Source of truth: the PRD (`docs/PRD.md` once exported, Phase 0). This plan turns it into concrete
decisions, file lists, sequencing and tests. Each phase ends with the PRD's "Done when" check plus the
extra checks listed here. Requirement IDs (FR-*/NFR-*) are referenced throughout.

Status legend for decisions: **[PRD]** taken straight from the PRD · **[PROPOSED]** fills a gap the PRD
leaves open · **[DEVIATION]** small change to something the PRD states; needs your OK (see §13).

---

## 1. What we are building (one paragraph)

Five Go services in one module (`gateway`, `user-service`, `orchestrator`, `container-service`,
`monitor-service`). Clients use REST `/v1` on the gateway. Reads and simple actions go gateway → gRPC
→ service. Multi-service workflows (create, delete) are orchestrated Sagas: gateway → orchestrator
(gRPC `StartSaga`) → Kafka commands/replies with participants, all via transactional outbox and
idempotent consumers. Each service owns one Postgres database. Everything emits slog JSON logs
(→ Filebeat → Logstash → Elasticsearch → Kibana) and Prometheus metrics (→ Grafana, Alertmanager).
monitor-service probes containers every 15 s and computes uptime/SLA.

---

## 2. Repository layout (concrete)

Module path: `github.com/frozenlake208/container-management-system` (repo root = PRD's `cms/`).

```
cmd/
  gateway/main.go  user-service/main.go  orchestrator/main.go
  container-service/main.go  monitor-service/main.go
internal/
  gateway/
    http/            # chi router, handlers, problem-JSON, SSE
    middleware/      # request_id, auth (60 s cache), rate limit, idempotency passthrough, masking, metrics
    clients/         # thin gRPC client wrappers (interfaces declared here, where consumed)
  user/
    domain/          # User, APIKey, Quota, Reservation, ErrQuotaExceeded, quota maths (pure)
    app/             # use cases: Authenticate, CreateUser, IssueKey, Reserve, Release, Get/SetQuota
    adapters/pg/     # sqlc queries, tx manager
    adapters/grpc/   # UserService server
    adapters/kafka/  # quota.commands consumer → app
  orchestrator/
    domain/          # saga definitions, engine (pure state transition), backoff policy
    app/             # StartSaga, HandleReply, ScanTimeouts, Resume
    adapters/pg/     # sagas, saga_steps, idempotency_keys, outbox
    adapters/grpc/   # OrchestratorService (StartSaga, GetSaga)
    adapters/kafka/  # quota.replies + container.replies consumers
  container/
    domain/          # Container, State machine, Spec validation, events
    app/             # sync ops (get/list/start/stop/restart/stats/logs), command handlers, reconciler
    adapters/docker/ # moby client wrapper (the ONLY Docker importer, FR-CS-01)
    adapters/pg/     # catalog, container_events, outbox, processed_messages
    adapters/grpc/   # ContainerService server
    adapters/kafka/  # container.commands consumer
    events/          # Docker events stream → catalog + outbox
  monitor/
    domain/          # uptime formula, SLA status, error budget, window maths (pure)
    app/             # prober scheduler, event reactor, rollup job, uptime query
    adapters/pg/     # targets projection, probes, uptime_daily
    adapters/grpc/   # MonitorService server (GetUptime)
    adapters/kafka/  # container.events consumer
    adapters/probe/  # HTTP prober
pkg/
  contracts/         # envelope, all commands/replies/events (with Version), testdata/*.json golden files
  kafkax/            # producer, consumer group (per-partition, manual commit), retry, DLQ, header propagation
  outbox/            # Writer (insert in caller tx) + Relay (poll, publish, mark sent, gauge)
  idempotency/       # processed_messages helper: Begin(tx, msgID) → (dup bool, storedReply)
  observability/     # slog handler, metrics registry, admin server, gRPC/HTTP interceptors, otel (opt)
  config/            # caarlos0/env loading + validation helpers
  pgx/ (pgutil)      # pool, tx helper, migrate-on-start (golang-migrate iofs)
  grpcx/             # server/client builders with interceptors, health service
api/
  openapi.yaml
  proto/cms/{user,container,orchestrator,monitor}/v1/*.proto   # + buf.yaml, buf.gen.yaml
  gen/               # generated Go (committed so builds don't need buf)
migrations/{users,orchestrator,containers,monitor}/NNNN_*.{up,down}.sql
deploy/
  docker-compose.yml  (+ profiles)  postgres/init.sql  kafka/create-topics.sh
  prometheus/{prometheus.yml,rules.yml}  alertmanager/alertmanager.yml
  grafana/{provisioning/,dashboards/*.json}  elk/{logstash.conf,filebeat.yml,ilm.json,kibana-saved-objects.ndjson}
build/Dockerfile      # one multi-stage Dockerfile, ARG SERVICE
test/e2e/  test/load/ (k6)  test/chaos/chaos.sh
scripts/demo.sh
docs/PRD.md  docs/PLAN.md  docs/adr/  docs/results.md  docs/architecture.(png|svg)
.github/workflows/{ci.yml,nightly-e2e.yml}
.golangci.yml  sqlc.yaml  .env.example  Makefile  CLAUDE.md  README.md
```

Note: the PRD names the "orchestrator" box as also needing a gRPC API (gateway → orchestrator arrow
in the diagram); I add `orchestrator.proto` to the PRD's `user/container/monitor.proto` list.

---

## 3. Cross-cutting design

### 3.1 Ports and processes [PROPOSED]

| Service           | Public       | gRPC  | Admin (`/metrics`, `/healthz`, `/readyz`) |
|-------------------|--------------|-------|-------------------------------------------|
| gateway           | :8080 (REST) | —     | :9100                                     |
| user-service      | —            | :9001 | :9101                                     |
| orchestrator      | —            | :9002 | :9102                                     |
| container-service | —            | :9003 | :9103                                     |
| monitor-service   | —            | :9004 | :9104                                     |

Gateway also answers `/healthz`, `/readyz` on :8080 without auth (PRD API table).
`/readyz` = DB ping + Kafka client ready + upstream gRPC health checks (gateway).

### 3.2 Service lifecycle (NFR-11)

`main.go` is thin: load config → build observability → build adapters → `app.Run(ctx)`.
`signal.NotifyContext(SIGTERM, SIGINT)` → ordered shutdown with a 20 s budget:
1. flip `/readyz` to 503; 2. stop consuming (pause fetch, let in-flight handlers finish);
3. gRPC `GracefulStop` / HTTP `Shutdown`; 4. outbox relay does a final flush; 5. close Kafka, pgx pool.
All goroutines run under an `errgroup` bound to the root ctx — no goroutine without cancellation.

### 3.3 Config (`pkg/config`) [PRD]

`caarlos0/env` structs per service, common block embedded: `SERVICE_NAME`, `ENV`, `LOG_LEVEL`,
`ADMIN_ADDR`, `DATABASE_URL`, `KAFKA_BROKERS`, `OTEL_ENABLED`, `OTEL_EXPORTER_OTLP_ENDPOINT`.
Service-specific (examples): `RATE_LIMIT_RPS=20`, `RATE_LIMIT_BURST=40`, `AUTH_CACHE_TTL=60s`,
`SAGA_STEP_TIMEOUT=30s`, `SAGA_PULL_TIMEOUT=300s`, `RECONCILE_INTERVAL=60s`, `PROBE_INTERVAL=15s`,
`PROBE_WORKERS=64`, `PROBE_TIMEOUT=2s`, `DEFAULT_QUOTA_*`, `BOOTSTRAP_OPERATOR_EMAIL`.
`.env.example` committed; secrets only via env/files.

### 3.4 Logging (`pkg/observability`) [PRD]

- `slog.NewJSONHandler(os.Stdout)` with `ReplaceAttr` renaming `time→ts`; constant attr `service`.
- A wrapping `slog.Handler` pulls `request_id`, `saga_id`, `container_id`, `trace_id` from ctx and adds
  them when present; helpers `observability.WithSagaID(ctx, id)` etc.
- Masking: never log API keys, env values, request bodies. Gateway logs method/route/status/latency
  only; `X-API-Key` and `Authorization` are redacted; `env` maps are logged as key names only;
  a `Redacted` `LogValuer` type for secret fields. Unit test asserts a key never appears in output.

### 3.5 Metrics [PRD]

One `prometheus.Registry` per service + Go/process collectors. Shared instruments:
`grpc_server_handled_total`/`grpc_server_handling_seconds` (interceptor),
`kafka_messages_consumed_total`/`kafka_handle_duration_seconds{topic,type,outcome}` (kafkax),
`outbox_pending_messages{service}` (relay polls `count(*) WHERE published_at IS NULL`),
plus `http_requests_total`/`http_request_duration_seconds{service,route,method,code}` in the gateway
(route = chi route pattern, never raw path → bounded cardinality). Service-specific metrics in §4.

### 3.6 Correlation (FR-GW-03)

- Gateway: `request_id` = UUIDv7 (`google/uuid` `NewV7`), echoed in `X-Request-ID` (an incoming valid
  one is accepted for client-side tracing).
- gRPC: unary/stream client interceptor writes `x-request-id` metadata; server interceptor reads it
  into ctx. Same for W3C `traceparent` when OTel is on.
- Kafka: headers `request_id`, `traceparent`, `reply_to`. Outbox rows persist headers (JSONB) so
  correlation survives the relay. Consumers restore ctx from headers before calling the handler.
- Tracing (optional): OTel SDK → OTLP → Jaeger in a `tracing` compose profile; off by default.

### 3.7 Errors

- Domain errors typed: `ErrNotFound`, `ErrInvalidTransition`, `ErrQuotaExceeded`, `ErrConflict`,
  `ErrValidation{Field,Reason}` … wrapped with `%w`.
- gRPC adapters map: NotFound→`NotFound`, Validation→`InvalidArgument`, InvalidTransition/Conflict→
  `FailedPrecondition`/`AlreadyExists`, Unauthenticated, PermissionDenied.
- Gateway maps gRPC codes → RFC 9457 `application/problem+json`
  `{type,title,status,detail,request_id}` (+ `errors[]` for validation). `type` URIs like
  `https://cms.local/problems/invalid-transition`. 404 for other users' containers (no enumeration).

### 3.8 Messaging reliability (all services) [PRD]

**Envelope** (`pkg/contracts`): `message_id` (UUIDv7), `type`, `version`, `saga_id`, `step`,
`occurred_at`, `payload` — plus **[DEVIATION]** `causation_id` (message_id of the command a reply
answers) and `direction` (`forward`/`compensate`) so the orchestrator matches replies exactly and drops
late/stale ones.

**Outbox (`pkg/outbox`)**
- `Writer.Add(ctx, tx, topic, key, envelope, headers)` — inserts in the caller's transaction. Handlers
  never touch the Kafka producer (CLAUDE.md hard rule; enforced by depguard: `app`/`domain` can't
  import franz-go).
- `Relay`: loop every 100 ms (+ `LISTEN/NOTIFY` wake-up to keep NFR-02 latency low):
  `SELECT … WHERE published_at IS NULL ORDER BY created_at LIMIT 500 FOR UPDATE SKIP LOCKED` →
  produce synchronously (acks=all, idempotent producer) → `UPDATE published_at`. Kafka down ⇒ rows
  stay, relay backs off, gauge rises (NFR-06, `OutboxBacklog` alert). Published rows purged after 7 d.
- Order: per-key order is preserved because the relay is a single goroutine per service that reads
  rows in `created_at, id` order and publishes each batch with `ProduceSync` before reading the next.

**Idempotent consumers (`pkg/idempotency`)**
- In the handler's tx: `INSERT INTO processed_messages(message_id) ON CONFLICT DO NOTHING`.
  Conflict ⇒ duplicate: load stored `reply`, re-enqueue it into the outbox (new message_id, same
  causation_id), commit, skip business logic. Otherwise run handler, store reply JSON, commit.
- Business-level idempotency on top (FR-CS-02, FR-US-03): handlers also check
  `(saga_id, step)` semantics — e.g. CreateContainer looks up the Docker container by label
  `cms.container_id` before creating; ReserveQuota is keyed by `saga_id` PK.

**Consumer (`pkg/kafkax`)** — franz-go consumer group, `DisableAutoCommit`, one goroutine per assigned
partition (keeps per-key order), handler runs → DB tx commits → `CommitRecords` (at-least-once).
Retry: 5 attempts with backoff (100 ms → 2 s) in-process; then publish to `<topic>.dlq` with headers
`error`, `attempts`, `original_topic/partition/offset` (direct produce here is fine: DLQ is
infrastructure, not a handler side effect), then commit. Poison (undecodable) messages go to DLQ at
once. Rebalance: `OnPartitionsRevoked` waits for in-flight handlers, commits.

**Topics** (created by an init container, auto-create off): `quota.commands`, `quota.replies`,
`container.commands`, `container.replies`, `container.events` + one `.dlq` each; 6 partitions, RF 1
locally (env-driven, 3 in shared envs). Keys exactly per PRD table.

### 3.9 Databases

One Postgres 17 instance, `deploy/postgres/init.sql` creates 4 DBs **and 4 roles** (each role can
`CONNECT` only to its own DB — enforces "no service reads another's tables" physically).
Migrations: golang-migrate files in `migrations/<db>/`, embedded with `embed.FS` and run at service
start (migrate takes a Postgres advisory lock, so concurrent starts are safe). `make migrate` runs the
same migrations through the migrate CLI for manual use. sqlc reads the migrations as its schema.

Schema = PRD schema plus these **[DEVIATION]/[PROPOSED]** additions (all explained in §13):
- `users`: unchanged; `api_keys.prefix` holds the key's 8-character public part, shown to identify a key.
- `orchestrator.sagas`: `+ idempotency_key TEXT, + request_hash BYTEA, + attempt INT,
  + next_attempt_at TIMESTAMPTZ`; unique `(user_id, idempotency_key)` where key not null;
  `+ outbox`, `+ processed_messages`.
- `containers.containers`: `UNIQUE(owner_id,name)` becomes a partial unique index
  `WHERE state NOT IN ('DELETED','FAILED')` so a name can be reused after delete/failure; `+ docker_name`,
  `+ host_ports` kept inside `ports` JSON (`host` filled with the chosen port).
- `monitor`: `+ targets` projection (container_id, owner_id, state, health_path, probe_url,
  has_docker_health, last_health, sla_target, updated_at) fed from `container.events` — monitor can't
  read the containers DB.

---

## 4. Service-by-service design

### 4.1 gateway (FR-GW-01…06)

- **Router**: chi; middleware order: recover → request_id → access log/metrics → (public routes:
  `/healthz`, `/readyz`, `/docs`, `/openapi.yaml`) → auth → rate limit → handlers.
- **Auth (FR-GW-02)**: `X-API-Key` → `user-service.Authenticate(key)` → `{user_id, role, key_id}`.
  In-memory TTL cache 60 s keyed by SHA-256(key) (never the plaintext); negative results cached 5 s;
  singleflight to collapse concurrent misses. Missing/invalid → 401 problem JSON.
  Operator-only routes (`/v1/admin/*`) → 403 for developers.
- **Rate limit (FR-GW-05)**: `golang.org/x/time/rate` token bucket per key_id (20 r/s, burst 40), LRU
  of limiters; 429 + `Retry-After` (seconds, ceil of `Reservation.Delay()`). In-memory (single gateway
  instance; ADR notes Redis for multi-instance).
- **Workflows (FR-GW-04, FR-GW-06)**: `POST /v1/containers` & `DELETE /v1/containers/{id}` call
  `orchestrator.StartSaga(type, user_id, payload, idempotency_key, request_hash)` → 202 +
  `Location: /v1/sagas/{saga_id}` + body. Idempotency is stored in the orchestrator DB (§13 Q3):
  same key + same body within 24 h → the original 202 response; same key + different body → 422.
- **Sync routes**: list/get/start/stop/restart/stats/logs → container-service gRPC with `caller`
  (user_id, role) in metadata. `GET /containers/{id}` merges container details + latest stats.
  `GET …/logs?tail=200&follow=true` → gRPC server stream → SSE (`text/event-stream`, flush per line,
  heartbeat comment every 15 s, ends on client disconnect via ctx).
- `GET …/uptime?from&to` → monitor gRPC. `GET /sagas/{id}` → orchestrator gRPC (owner or operator).
  `GET /me/quota` and `PUT /admin/users/{id}/quota` → user-service gRPC.
- **OpenAPI (FR-GW-01)**: hand-written `api/openapi.yaml` (spec-first), embedded; Swagger UI assets
  embedded (no CDN) served at `/docs`. Contract test validates every handler's responses against the
  spec with kin-openapi.
- Validation of the create body in the gateway (fast 400) and again in the container domain:
  name `^[a-z0-9][a-z0-9_.-]{0,62}$`; image non-empty ref; cpu_millis 10…(quota); memory_mib ≥ 6;
  ports 1–65535, host 0 or 1024–65535, protocol tcp|udp; env keys `^[A-Za-z_][A-Za-z0-9_]*$`;
  health_path starts with `/`; restart_policy ∈ {no, on-failure, always, unless-stopped};
  0 < sla_target ≤ 100.
- Pagination: `page_size` (default 50, max 200) + opaque `page_token` (base64 of `(created_at,id)`
  keyset cursor).

### 4.2 user-service (FR-US-01…05)

- API key format `cms_<prefix8>_<secret32>` (crypto/rand, base62). Store `sha256(full key)` in
  `key_hash`, `prefix` for display. Plaintext returned once on creation only.
- **Bootstrap [PROPOSED]**: on start, if `BOOTSTRAP_OPERATOR_EMAIL` is set and no operator exists,
  create it and print its key once to stdout (and `make demo` reads it). Plus operator admin routes
  (see §13 Q2): `POST /v1/admin/users`, `POST /v1/admin/users/{id}/keys`,
  `DELETE /v1/admin/users/{id}/keys/{key_id}`, `GET /v1/admin/users/{id}/quota`.
  New users get a default quota from env.
- **Reserve (FR-US-03/04)** in one tx: if a reservation row for `saga_id` exists → return the same
  outcome (held ⇒ QuotaReserved; released ⇒ QuotaRejected "already released"); else
  `SELECT … FROM quotas WHERE user_id=$1 FOR UPDATE`; usage = `count(*), sum(cpu), sum(mem)` over held
  reservations; if `usage + req > quota` → QuotaRejected{reason: QUOTA_EXCEEDED, detail which
  dimension}; else insert held reservation → QuotaReserved. Reply written to outbox in the same tx.
- **Release**: payload carries `reservation_saga_id` (the *create* saga's id — the delete saga must
  release the reservation made by the create saga; container catalog stores `created_saga_id`).
  `UPDATE … SET status='released'` (no-op if already released) → QuotaReleased. Releasing an unknown
  saga inserts a `released` tombstone so a late ReserveQuota for it is rejected (protects against
  reserve-after-release on timeout).
- Domain: pure `Quota.Fits(usage, req) error` and `Usage` maths — table-driven tests.
- gRPC: `Authenticate`, `GetQuota` (quota + usage), `SetQuota`, `CreateUser`, `CreateAPIKey`,
  `RevokeAPIKey`.

### 4.3 orchestrator (FR-OR-01…05)

**Engine (pure, `internal/orchestrator/domain`)**
```go
type StepDef struct {
    Name        string
    Topic       string                         // quota.commands | container.commands
    Command     func(SagaData) contracts.Command
    Compensate  func(SagaData) *contracts.Command // nil = no compensation
    Timeout     time.Duration
    ForwardOnly bool                           // retried, never compensated (delete steps 2/3)
    OnSuccess   func(*SagaData, contracts.Reply)  // e.g. store docker_id, host ports
}
type Engine struct{ defs map[SagaType][]StepDef; backoff Backoff }
func (e Engine) Start(s Saga) (Saga, []Outgoing)
func (e Engine) OnReply(s Saga, r Reply, now time.Time) (Saga, []Outgoing, StepRecord)
func (e Engine) OnTimeout(s Saga, now time.Time) (Saga, []Outgoing, StepRecord)
```
The engine returns the new state + commands to emit; the app layer writes saga row, `saga_steps`
row(s) and outbox rows **in one transaction** (FR-OR-02). No I/O in the domain → exhaustive unit tests.

**States**: `STARTED → RUNNING (current_step=n) → COMPLETED`; on failure `COMPENSATING →
COMPENSATED`; compensation exhausted → `FAILED_NEEDS_ATTENTION`. API renders `RUNNING_STEP(n)` as
`{"status":"RUNNING_STEP","current_step":n}`. `error` holds the first failure reason (e.g.
`QUOTA_EXCEEDED`), so a COMPENSATED create shows why.

**CreateContainer** (orchestrator generates `container_id` = UUIDv7 at start so 202 can return it):
1. ReserveQuota (key user_id) → QuotaReserved | QuotaRejected — comp: ReleaseQuota
2. PullImage (300 s timeout) → ImagePulled | ImagePullFailed — comp: none
3. CreateContainer → ContainerCreated{docker_id, ports} | ContainerCreateFailed — comp: RemoveContainer(force)
4. StartContainer → ContainerStarted | ContainerStartFailed — comp: StopContainer
5. Register monitoring = the `started` event on `container.events` (no reply; saga completes at 4).

**DeleteContainer**:
1. MarkDeleting → Marked | MarkDeletingFailed (e.g. not found / in-flight saga) — comp: RestoreState
2. RemoveContainer (stop+remove, force) → ContainerRemoved — forward-only, retried
3. ReleaseQuota(reservation_saga_id = created_saga_id) → QuotaReleased — forward-only, retried

**Timeouts (FR-OR-03)**: `deadline_at = now + step timeout` set when a command is enqueued. Scanner
every 1 s: `SELECT id FROM sagas WHERE status IN ('RUNNING','COMPENSATING') AND deadline_at < now()
FOR UPDATE SKIP LOCKED LIMIT 100` → `OnTimeout`. **[PROPOSED]** A timed-out step *may still have
happened*, so its own compensation runs too (all compensations are idempotent: RemoveContainer of a
non-existent container = success; ReleaseQuota of an unknown saga = tombstone). Without this, a late
`CreateContainer` would leave an orphan, breaking UC-1 "nothing left behind".

**Compensation retries (FR-OR-04)**: failure reply or timeout on a compensation → `attempt++`,
`next_attempt_at = now + min(1s·2^(attempt-1), 60s)` (+ jitter), scanner re-sends with a new
message_id; after 10 attempts → `FAILED_NEEDS_ATTENTION`, metric + error log. Forward-only delete
steps use the same backoff; after 10 failures → `FAILED_NEEDS_ATTENTION` (never compensated).
Delete step 2 *definitive* failure before anything was removed → RestoreState → COMPENSATED.

**Late/duplicate replies**: ignored unless `causation_id` == the saga's current outstanding command
id; still recorded in logs, and the message is marked processed.

**Resume (FR-OR-02, NFR-05)**: nothing in-memory is authoritative. On start: relay sends any unsent
outbox rows; scanner picks up expired deadlines; replies arriving for persisted sagas are handled
normally. So a killed orchestrator resumes from the DB with no special path, which is what makes
NFR-05 testable.

**Metrics**: `saga_started_total{type,outcome}` (outcome=accepted|duplicate), `saga_finished_total
{type,outcome=completed|compensated|failed_needs_attention}`, `saga_duration_seconds{type,outcome}`,
`saga_in_flight{type}` (refreshed from DB every 5 s so it is right after restarts),
`saga_needs_attention` gauge.

**gRPC**: `StartSaga`, `GetSaga` (saga + steps ordered by id).

### 4.4 container-service (FR-CS-01…07)

**State machine (domain)**:
```
PENDING → CREATING → RUNNING ⇄ STOPPED → DELETING → DELETED
any non-terminal pre-RUNNING state → FAILED;  RUNNING|STOPPED|FAILED → DELETING;  DELETING → (RestoreState) previous
```
Table-driven test enumerates every (from,to) pair: allowed ones pass, all others return
`ErrInvalidTransition` (Phase 1 "done when").

**Command handlers (Kafka, idempotent on (saga_id, step))**:
- `PullImage`: insert the catalog row as `PENDING` (so `GET /containers/{id}` shows it during the
  saga), then pull with progress drained. A name clash hits the unique index here and is returned as
  `ImagePullFailed{code: NAME_TAKEN}`, which compensates the quota. §13 Q5 adds an optional fast
  409 check at saga start.
- `CreateContainer`: `PENDING→CREATING`; look up by label first (idempotent); create with:
  `NanoCPUs = cpu_millis·1e6`, `Memory = MiB·2^20`, port bindings (host 0 ⇒ Docker picks; read back
  via inspect and stored), env, `RestartPolicy`, labels `cms.owner`, `cms.container_id`,
  `cms.saga_id`, `SecurityOpt: no-new-privileges`, `Privileged:false`, `PidsLimit` (NFR-08),
  attached to the `cms-workloads` network (so monitor can probe it). Emits `created` event.
- `StartContainer`: start, `CREATING→RUNNING` (reply only after Docker confirms running).
- `StopContainer` (compensation), `RemoveContainer` (force; not-found = success; `→DELETED`, or
  `→FAILED` when it is a create compensation), `MarkDeleting` (rejects if PENDING/CREATING),
  `RestoreState`.
- Each handler: one tx = processed_messages + catalog change + `container_events` row + outbox
  (reply + event). Docker call happens before the tx commits; Docker ops are idempotent by label
  lookup, so a crash between Docker and commit just repeats safely on redelivery.

**Sync gRPC (FR-CS-07)**: Get, List (owner-scoped; operator may list all with `owner` filter),
Start, Stop(timeout), Restart, Stats (one-shot `ContainerStatsOneShot`, CPU% computed from deltas),
Logs (tail; follow as server stream; demultiplex stdcopy). Start/Stop/Restart lock the row
(`SELECT … FOR UPDATE`), validate the transition (409 if PENDING/CREATING/DELETING), call Docker,
update state + event + outbox, commit.

**Docker events (FR-CS-05)**: subscribe with filter `label=cms.container_id`, types
`start, die, oom, health_status`; reconnect with `since=<last event time>`. Mapping into
`container.events`: start→`started`, die→`stopped` if the catalog's desired state is STOPPED/DELETING
(user intent; the handler reads the row `FOR UPDATE`, so it waits for an in-progress stop tx) else
`died`, oom→`oom`, health_status→`health_changed`. Handlers emit `created`, `removed`; reconciler
emits `drift_detected`. A small in-process "expected transitions" registry suppresses the `died` for
a user-initiated restart.

**Reconciler (FR-CS-06, NFR-07)**: every 60 s, `ContainerList(all, label=cms.container_id)` vs
catalog rows not in {DELETED}. Skips rows with a saga in flight (PENDING/CREATING/DELETING).
- Catalog RUNNING/STOPPED but missing in Docker → mark `FAILED`, `drift_detected{kind:missing}`.
- Docker running but catalog STOPPED (or vice versa, started/stopped outside CMS) →
  `drift_detected{kind:state_mismatch}`, catalog follows observed state.
- Docker has `cms.*` container with no/DELETED catalog row → `drift_detected{kind:orphan}`,
  **never deleted** (no saga).
- Metrics `cms_reconciler_drift_total{kind}`, `cms_container_state{container_id,owner,state}` (0/1)
  refreshed each cycle.

**Docker SDK**: official moby client (`github.com/docker/docker/client` or the newer split
`github.com/moby/moby/client` — picked in Phase 1 by Go-version compatibility). Only
`internal/container/adapters/docker` imports it (depguard rule).

### 4.5 monitor-service (FR-MS-01…05)

- **Targets projection**: consumes `container.events` (+ one-off gRPC `List` sync at startup to
  backfill) into `targets`. `created` carries health_path, ports, sla_target, owner;
  `started/stopped/died/oom/health_changed/removed` update state/health.
- **Prober (FR-MS-01/02)**: ticker every `PROBE_INTERVAL`; snapshot of targets; worker pool
  (`PROBE_WORKERS`, default 64) with per-probe timeout 2 s, whole cycle bounded by the interval.
  Per target: STOPPED (user) → `excluded`; RUNNING with Docker healthcheck → last `health_changed`
  status (healthy=up, unhealthy=down, starting=excluded? → see §13 Q7); RUNNING with health_path →
  `GET http://<docker_name>:<container_port><health_path>` on `cms-workloads` network, 2xx/3xx=up;
  else running/not-running from the projection. One row per container per interval;
  `probed_at` truncated to the interval boundary (keeps PK unique, makes counts exact). Batch insert
  with `COPY`/multi-row insert. Metric `cms_probe_cycle_seconds` + `cms_probe_latency_seconds`
  histogram (heatmap on SLA dashboard). NFR-04: 500 targets / 64 workers / 2 s timeout ⇒ worst case
  ≈ 16 s if *all* time out, so a cycle deadline cancels stragglers as `down{reason:timeout}`; typical
  cycle ≪ 5 s.
- **Event reaction (FR-MS-04)**: `died`/`oom` → insert a `down` probe immediately (reason=die/oom)
  and mark target down until the next successful probe.
- **Stats (FR-MS-05)**: separate loop every 15 s calls container-service gRPC `StatsBatch` (monitor
  has no Docker socket) → `cms_container_cpu_percent`, `cms_container_memory_bytes`;
  `cms_container_restarts_total` from inspect RestartCount deltas; probe latency.
- **Uptime (FR-MS-03)**, pure domain:
  `uptime = up/(up+down)·100`; `null` when up+down = 0; `downtime_minutes = down·interval`;
  status `met` if uptime ≥ sla_target else `breached`; `error_budget_minutes =
  (1 − target/100)·minutes_in_calendar_month(to) − downtime_this_month`.
  Window query: raw `probes` for days within 14-day retention, `uptime_daily` for older full days,
  summed. Response `{uptime_percent, downtime_minutes, sla_target, status, error_budget_minutes,
  samples}`. Unit tests with fixed probe sets incl. excluded-only and empty windows; hand-calc test to
  0.01 %.
- **Gauges**: every 60 s one aggregate query per window (1h, 24h, 30d) grouped by container →
  `cms_container_uptime_ratio{container_id,window}`; `cms_container_sla_breached{container_id}` from
  the 30d window (§13 Q6). Series deleted when a container is removed.
- **Rollup**: daily at 00:10 UTC under `pg_try_advisory_lock`: upsert yesterday into `uptime_daily`
  (idempotent), delete probes > 14 d and rollups > 400 d.

---

## 5. Contracts

### 5.1 Kafka message types (`pkg/contracts`, all with `Version int`)

| Topic | Messages |
|---|---|
| quota.commands | ReserveQuota{user_id, container_id, cpu_millis, memory_mib}, ReleaseQuota{user_id, reservation_saga_id} |
| quota.replies | QuotaReserved, QuotaRejected{reason, detail}, QuotaReleased |
| container.commands | PullImage{container_id, owner_id, name, image, spec…}, CreateContainer{container_id, spec}, StartContainer, StopContainer{timeout}, RemoveContainer{force, final_state}, MarkDeleting, RestoreState |
| container.replies | ImagePulled/ImagePullFailed, ContainerCreated{docker_id, ports}/ContainerCreateFailed, ContainerStarted/ContainerStartFailed, ContainerStopped/ContainerStopFailed, ContainerRemoved/ContainerRemoveFailed, Marked/MarkDeletingFailed, StateRestored/RestoreStateFailed |
| container.events | created, started, stopped, died, oom, health_changed, removed, drift_detected |
| *.dlq | original record + `error`, `attempts`, origin headers |

Golden JSON in `pkg/contracts/testdata/<type>.v1.json`; test round-trips every type (marshal ==
golden, unmarshal → struct equal). Failure replies carry `{code, message, retryable}`.

### 5.2 gRPC (`api/proto/cms/*/v1`)

`UserService`: Authenticate, GetQuota, SetQuota, CreateUser, CreateAPIKey, RevokeAPIKey.
`OrchestratorService`: StartSaga, GetSaga.
`ContainerService`: Get, List, Start, Stop, Restart, Stats, StatsBatch, Logs (server stream).
`MonitorService`: GetUptime.
All expose `grpc.health.v1`. buf lint + breaking checks in CI.

### 5.3 REST — as PRD table, plus the admin user/key routes in §4.2 (pending your OK).

---

## 6. Local infrastructure (deploy/docker-compose.yml)

Compose project `cms`, networks `cms-internal` and `cms-workloads`.
- **Core**: postgres:17 (+ init.sql), apache/kafka (KRaft single node), `kafka-init` (create topics),
  the 5 services built from `build/Dockerfile` (distroless static, non-root; container-service runs
  with the Docker socket mounted and `group_add` of the socket's GID).
- **Observability** (added Phase 6): prometheus, alertmanager, grafana (provisioned datasources +
  4 dashboards), elasticsearch 8 (single node, 1 GB heap, security off locally), logstash,
  kibana (+ saved objects import job), filebeat (docker autodiscover), cadvisor, node-exporter,
  kafka-exporter. Optional `tracing` profile: jaeger.
- Healthchecks on every container; services `depends_on: condition: service_healthy`.
- `make up` = everything (NFR-10 < 3 min, measured in Phase 6); `make up-core` = no ELK for fast dev
  loops.

Makefile targets: `up`, `up-core`, `down`, `logs`, `ps`, `build`, `test` (unit, `-race`, coverage
report), `test-int` (`-tags integration`), `test-e2e`, `cover` (fails < 70 % on domain/app), `lint`
(golangci-lint), `sec` (gosec + govulncheck), `gen` (buf + sqlc + mocks), `migrate`, `load` (k6),
`chaos`, `demo`, `tools`.

Tooling pinned with Go `tool` directives in `go.mod` (`go tool sqlc`, `go tool buf`, …) so contributors
need nothing but Go and Docker.

---

## 7. Lint, security, CI

- `.golangci.yml` (v2): errcheck, govet, staticcheck, revive, gosec, bodyclose, contextcheck,
  errorlint, wrapcheck (adapters), noctx, sqlclosecheck, rowserrcheck, gocritic, misspell, depguard.
  depguard rules: `internal/*/domain` may import only stdlib + `pkg/contracts` (no pgx, franz-go,
  docker, grpc, net/http, adapters); only `internal/container/adapters/docker` may import the Docker SDK;
  `internal/*/app` may not import adapters.
- `.github/workflows/ci.yml`: jobs `lint`, `unit` (race + coverage gate), `sec` (gosec, govulncheck),
  `contract` (golden + kin-openapi), `integration` (testcontainers on ubuntu-latest), `build-images`
  (matrix over 5 services, buildx cache), `buf` (lint/breaking).
- `nightly-e2e.yml`: compose up, run `test/e2e`, upload logs on failure.

---

## 8. Phased build plan (PRD §Build plan, expanded)

Each phase = its own session per the PRD, ending with: `make test`, `make lint` green, "Done when"
proven with command output, README + `docs/results.md` "covered requirements" updated, Conventional
Commit(s) referencing IDs (`feat(container): state machine [FR-CS-04]`), pushed to the branch.

### Phase 0 — Scaffold
Files: `go.mod`, layout skeleton, `cmd/*/main.go` stubs, `pkg/config`, `pkg/observability` (slog
handler, registry, admin server with `/metrics` `/healthz` `/readyz`, shutdown helper),
`build/Dockerfile`, `deploy/docker-compose.yml` (Postgres + Kafka + kafka-init + 5 stub services),
`deploy/postgres/init.sql`, `Makefile`, `.golangci.yml` (incl. depguard), `.github/workflows/ci.yml`
(lint + unit), `.env.example`, `CLAUDE.md` (PRD starter + layout notes), `docs/PRD.md` (PDF exported
to Markdown), `docs/adr/0001-record-architecture-decisions.md`, `README.md` skeleton.
Tests: config parsing, slog handler fields/`ts` rename/masking, admin server endpoints.
**Done when**: `make up && make lint && make test` pass; `curl :910{0..4}/healthz` → 200 for all 5.

### Phase 1 — container-service on its own
FR-CS-01…07 (Kafka parts stubbed until Phase 3/4: events written to `container_events` and outbox
table but relay not yet wired). Files: `migrations/containers/*` (containers, container_events,
outbox, processed_messages), `sqlc.yaml`, container domain (state machine, spec validation),
docker adapter, pg adapter, app (sync ops, reconciler), `api/proto/cms/container/v1`, grpc adapter,
`pkg/pgutil`, `pkg/grpcx`.
Tests: unit – every illegal transition rejected, spec validation, CPU% maths; integration (testcontainers
Postgres + real Docker) – create/start/stop/remove `nginx` via gRPC, labels + limits + no-new-privileges
asserted by inspect; reconciler detects a container removed by hand within 2 cycles (NFR-07);
logs tail/stream.
**Done when**: integration test creates, starts, stops, removes a real nginx through gRPC; state-machine
tests reject every illegal transition.

### Phase 2 — gateway + user-service
FR-GW-01/02/03/05, FR-US-01/02/04/05 (sync parts), FR-CS-07 via gateway. Files: users migrations,
user domain/app/adapters, `user.proto`, gateway router/middleware/handlers/clients, `api/openapi.yaml`,
Swagger UI embed, problem JSON, bootstrap operator.
Tests: unit – quota maths, key hashing/format, rate limiter (fake clock), auth cache TTL & negative
cache, problem mapping table; integration – **20 parallel reservations against a quota of 10 → exactly
10 succeed** (row lock); contract – handler responses validate against openapi.yaml.
**Done when**: `curl -H 'X-API-Key: …'` lists/starts/stops containers; wrong key → 401; parallel test
passes.

### Phase 3 — Messaging foundation (use plan mode, per PRD tip)
`pkg/contracts` (all types + golden files), `pkg/kafkax`, `pkg/outbox`, `pkg/idempotency`; wire outbox
relay + `container.events` publishing (Docker events stream) in container-service; `kafka_*` and
`outbox_pending_messages` metrics. ADR: transactional outbox.
Tests (testcontainers Postgres + Kafka): duplicate message processed once and stored reply re-sent;
outbox row written while Kafka is stopped is delivered after Kafka restarts; poison message lands in
`<topic>.dlq` with error header after 5 attempts; per-key ordering preserved across partitions.
**Done when**: those three integration tests pass.

### Phase 4 — Orchestrator + sagas (use plan mode)
FR-OR-01…05, FR-US-03, FR-CS-02, FR-GW-04/06. Files: orchestrator migrations, domain engine + saga
definitions, app, pg store, scanner, grpc (`orchestrator.proto`), Kafka handlers in user-service and
container-service, gateway POST/DELETE + `/v1/sagas/{id}` + Idempotency-Key. ADR: orchestration vs
choreography.
Tests: unit – engine transition table for both sagas (every step success/fail/timeout, compensation
order n-1…1, backoff schedule, FAILED_NEEDS_ATTENTION after 10, late reply ignored); e2e – happy path;
quota rejected (nothing created); bad image (quota released); start fails (container removed + quota
released); orchestrator killed mid-saga resumes and finishes (NFR-05); Idempotency-Key replay returns
the same saga_id.
**Done when**: those e2e tests pass.

### Phase 5 — monitor-service + SLA
FR-MS-01…05. Files: monitor migrations (+ targets), domain uptime/SLA/error budget, prober, event
consumer, rollup, `monitor.proto`, gateway `/uptime` route, StatsBatch RPC.
Tests: unit – uptime formula vs fixed probe sets (incl. excluded, no-data → null, mixed raw+daily
windows, error budget for 28/30/31-day months); integration – rollup idempotency; e2e – kill a
container → uptime falls and `cms_container_sla_breached` flips to 1.
**Done when**: as PRD.

### Phase 6 — Full observability + hardening
Compose: Prometheus, Alertmanager, Grafana (4 dashboards: Platform overview, Sagas, Containers, SLA),
ELK + Filebeat (+ ILM 14 d, Kibana saved searches by `saga_id` and `level:error`), cAdvisor,
node-exporter, kafka-exporter. `rules.yml`: SLABreached, SagaStuck, SagaNeedsAttention,
OutboxBacklog, ContainerCrashLoop (`increase(cms_container_restarts_total[10m]) > 3`). Graceful
shutdown audit (NFR-11), log masking audit, k6 scripts (`test/load`: reads 200 r/s, create latency,
50 concurrent creates vs tight quota, 500 containers probe cycle), `test/chaos/chaos.sh`
(`docker kill`/`pause` random service or Kafka). OTel wiring behind a flag + Jaeger profile.
**Done when**: NFR-01…11 measured and recorded in `docs/results.md`; 4 dashboards show live data;
Kibana `saga_id` search shows one saga across 3+ services.

### Phase 7 — Portfolio polish
README (what/why, architecture diagram, how to run, demo GIF), ADRs (orchestration vs choreography,
outbox, Postgres vs ClickHouse for probes, idempotency-key placement, docker.sock policy), `make demo`
(creates containers, kills one, shows the alert firing), release-checklist pass.
**Done when**: fresh clone → `make up && make demo` works following only the README.

---

## 9. Requirement → phase → test traceability

| ID | Phase | Proof |
|---|---|---|
| FR-GW-01 | 2 | contract test vs openapi.yaml; `/docs` serves UI |
| FR-GW-02 | 2 | auth middleware unit + e2e 401 |
| FR-GW-03 | 2/3 | middleware unit; integration asserts header in gRPC md + Kafka headers |
| FR-GW-04 | 4 | e2e 202 + Location |
| FR-GW-05 | 2 | limiter unit (fake clock) + handler 429/Retry-After |
| FR-GW-06 | 4 | e2e replay + different-body 422 |
| FR-US-01 | 2 | unit hashing; integration key shown once |
| FR-US-02 | 2 | domain quota tests |
| FR-US-03 | 4 | integration duplicate ReserveQuota → one row |
| FR-US-04 | 2/4 | 20-parallel test; QUOTA_EXCEEDED reason |
| FR-US-05 | 2 | handler + integration |
| FR-OR-01 | 4 | engine unit + e2e |
| FR-OR-02 | 4 | kill-mid-saga e2e |
| FR-OR-03 | 4 | engine timeout unit; scanner integration |
| FR-OR-04 | 4 | backoff schedule unit; NEEDS_ATTENTION metric |
| FR-OR-05 | 4 | e2e GET /v1/sagas/{id} |
| FR-CS-01 | 1 | depguard rule + compose (only service with socket) |
| FR-CS-02 | 1/4 | duplicate command integration |
| FR-CS-03 | 1 | inspect asserts limits/ports/env/labels/policy |
| FR-CS-04 | 1 | state machine table test |
| FR-CS-05 | 3 | integration: docker kill → `died` on topic |
| FR-CS-06 | 1/3 | manual drift injection test (NFR-07) |
| FR-CS-07 | 1/2 | gRPC integration + gateway e2e |
| FR-MS-01…05 | 5 | unit + e2e as Phase 5 |
| NFR-01…04 | 6 | k6 |
| NFR-05/06 | 4/3/6 | e2e + chaos |
| NFR-07 | 1 | reconciler integration |
| NFR-08/09 | 0–6 | compose review, gosec/govulncheck CI |
| NFR-10/11 | 6 | timed `make up`; SIGTERM test |
| NFR-12 | all | coverage gate + lint in CI |

Every test name embeds the ID, e.g. `TestStateMachine_FR_CS_04_RejectsIllegalTransitions`.

---

## 10. Test strategy details

- **Unit** (`make test`, seconds): domain + app with hand-written fakes for ports (interfaces declared
  in `app`). `-race` always. Fake clock injected everywhere time matters (limiter, scanner, prober,
  uptime).
- **Integration** (`//go:build integration`): testcontainers Postgres 17 + Kafka; real Docker for
  container-service. Shared helpers in `internal/testutil` (start PG with migrations, start Kafka with
  topics).
- **Contract**: golden JSON + kin-openapi response validation.
- **E2E** (`test/e2e`, `//go:build e2e`): black-box against `make up`, using only REST + Prometheus API.
  Helpers: `waitSaga(id, terminal)`, `waitMetric(query, value)`.
- **Load**: k6 scripts with thresholds mirroring NFR-01…04; results pasted into `docs/results.md`.
- **Chaos**: bash script driving `docker kill/pause/unpause` with a seed; asserts all sagas terminal
  within 2 min and outbox drains.

---

## 11. Risks and mitigations

| Risk | Mitigation |
|---|---|
| Orphaned Docker containers from timed-out create steps | compensate the timed-out step too (§4.3) + reconciler orphan report |
| Misclassifying user stop as crash (uptime wrongly down) | row-lock ordering + intent registry (§4.4) |
| NFR-02 (<3 s) with 4 Kafka round trips + polling relay | 100 ms relay poll + LISTEN/NOTIFY, linger 0–5 ms, cached image |
| NFR-04 with slow/hanging health endpoints | bounded worker pool, 2 s per-probe timeout, cycle deadline |
| ELK makes `make up` > 3 min / too much RAM | heap limits, healthcheck tuning, `up-core` for dev, measure in Phase 6 |
| Docker SDK module churn (docker/docker → moby/moby) | isolate in one adapter; choose in Phase 1 |
| Kafka rebalance duplicates | idempotent consumers + business idempotency |
| Cardinality blow-up on per-container metrics | only managed containers, series deleted on removal, 500 cap is fine |
| This cloud sandbox has a Docker CLI but no running daemon | try `dockerd` in Phase 0; otherwise integration/e2e run in GitHub Actions and on your laptop |

---

## 12. ADRs to write (docs/adr)

0001 record decisions · 0002 orchestration over choreography · 0003 transactional outbox + idempotent
consumers · 0004 Postgres (not ClickHouse) for probes · 0005 Idempotency-Key stored in orchestrator ·
0006 Docker socket access policy (container-service + read-only infra agents) · 0007 monitor reads
via event-fed projection, not the containers DB · 0008 timed-out steps compensate themselves.

---

## 13. Open questions / decisions needing your OK

1. **Go version.** PRD says "latest stable". This sandbox has Go 1.24.7 and golangci-lint 2.5 (built
   with 1.25). Pin `go 1.25` (or whatever your laptop/CI has)? Newer than the linter's build version
   breaks lint.
2. **User & key management.** The PRD API has no way to create users or keys. Proposal: bootstrap an
   operator from `BOOTSTRAP_OPERATOR_EMAIL` (key printed once) + operator routes
   `POST /v1/admin/users`, `POST/DELETE /v1/admin/users/{id}/keys…`.
3. **Idempotency-Key storage.** The gateway has no DB in the PRD. Proposal: store keys in the
   orchestrator DB (unique `(user_id, key)`, 24 h TTL, 422 on body mismatch). Alternative: add Redis.
4. **docker.sock (NFR-08) vs Filebeat/cAdvisor.** Both need Docker host access to work. Proposal:
   "only container-service" applies to CMS services; Filebeat/cAdvisor get read-only mounts, recorded
   in an ADR.
5. **Name uniqueness.** PRD has `UNIQUE(owner_id, name)`; with soft states (FAILED/DELETED rows kept)
   names could never be reused. Proposal: partial unique index excluding DELETED/FAILED. Also: check
   the name synchronously at saga start (fast 409) in addition to the DB constraint?
6. **SLA breached gauge window.** Proposal: rolling 30 d (error budget stays calendar-month as the PRD
   says). Alternative: calendar month for both.
7. **Docker health `starting`.** Count as `excluded` (proposal) or `down`?
8. **Timed-out step compensates itself** (§4.3) — a refinement of "compensate n-1…1". OK?
9. **Envelope additions** `causation_id`, `direction` and the schema additions in §3.9 — OK?
10. **Operator visibility.** Operators can list/read all containers and sagas; developers only their
    own (404 otherwise). OK?
11. **Cadence.** PRD says one phase per session. Should I follow that strictly (stop after Phase 0 and
    wait for review), committing and pushing each phase to `claude/happy-sagan-8hptim`?
