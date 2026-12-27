# Architecture decision records

One file per decision: why it was needed, what was decided, what it costs. A
decision that departs from [the PRD](../PRD.md) says so.

| # | Decision | Departs from the PRD |
|---|---|---|
| [0001](0001-orchestrated-sagas.md) | Sagas are orchestrated, not choreographed | no |
| [0002](0002-outbox-and-idempotent-consumers.md) | Transactional outbox and idempotent consumers | no |
| [0003](0003-postgres-for-probes.md) | Postgres, not ClickHouse, stores probes | no |
| [0004](0004-idempotency-keys-in-orchestrator.md) | Idempotency keys live in the orchestrator's database | fills a gap |
| [0005](0005-bootstrap-operator.md) | The first operator comes from configuration; admin routes exist | adds routes |
| [0006](0006-docker-socket.md) | Who may use the Docker socket | yes: two infrastructure agents |
| [0007](0007-monitor-projection.md) | The monitor builds its own view from events | no |
| [0008](0008-saga-failure-policy.md) | When a saga retries, undoes, or gives up | fills gaps |
| [0009](0009-uptime-rules.md) | What counts as up, down and excluded | yes: `SLABreached` waits 3 min 30 s, not 5 min; adds `ContainerDown` |
| [0010](0010-go-version.md) | Go 1.27 | no (the plan said 1.25) |
| [0011](0011-web-page.md) | A small web page, served by the gateway | yes: the PRD has no web UI |
