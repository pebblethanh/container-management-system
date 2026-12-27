# 0004. Idempotency keys live in the orchestrator's database

**Context.** FR-GW-06 asks for `Idempotency-Key` on creates. The gateway has no
database, and a separate store would open a gap: key saved but saga not started,
or the reverse.

**Decision.** The gateway passes the key on. The orchestrator stores it in the
transaction that starts the saga, unique per user, for 24 hours, with a hash of
the request.
- Same key, same request: the first answer again, marked
  `Idempotent-Replayed: true`.
- Same key, different request: 422.
- Two at the same time: the unique index lets one through; the other replays it.

**Consequences.** Exactly one saga per key, whatever crashes when. The gateway
asks for a replay before its own checks, so a repeated create is not refused
because its name is now taken, by itself. Start, stop, restart and delete are
naturally repeatable and ignore the header.
