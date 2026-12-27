# Container Management System (CMS)

Go microservices that manage Docker containers. Spec: docs/PRD.md (source of truth; requirement IDs FR-*/NFR-*).
Accepted departures from the PRD: docs/adr/.

## Services
gateway (REST) · user-service (users, API keys, quotas) · orchestrator (sagas) ·
container-service (ONLY service using the Docker API) · monitor-service (probes, uptime/SLA)

## Commands
- make up / make down       # full local stack (make up-core: without the observability stack)
- make test                 # unit tests (fast, run after every change)
- make test-int             # integration tests (testcontainers, needs Docker)
- make test-e2e             # black-box tests against a running stack
- make lint                 # golangci-lint, must be clean
- make gen                  # sqlc + buf (generated code is committed)
- make migrate              # apply migrations by hand (services also do it at start)

## Hard rules
- Never publish to Kafka from a handler directly: write to the outbox in the same tx.
- Every consumer is idempotent via processed_messages; commit offsets after the DB commit.
- Domain packages import nothing from adapters (depguard enforces this).
- context.Context first, errors wrapped with %w, typed domain errors (pkg/apperr).
- slog JSON logs with request_id / saga_id / container_id; never log secrets or env values.
- No new dependency without saying why in the PR description.
- Tests: table-driven; name tests after the requirement ID they cover.

## Workflow
1. Read the relevant PRD section and restate the plan before coding.
2. Write or adjust tests first for domain logic.
3. Implement, run make test + make lint, fix until green.
4. Summarise what changed and which FR/NFR IDs are now covered.
