# 0003. Postgres, not ClickHouse, stores probes

**Context.** 500 containers probed every 15 s make 2.9 million rows a day. That
is a time-series workload, for which ClickHouse is the usual answer.

**Decision.** Postgres, with a nightly roll-up into daily totals per container.
Raw probes are kept for 14 days, daily totals for 400. A window is answered from
whole days in the totals plus the raw rows at its edges
(`internal/monitor/domain/uptime.go`).

**Consequences.**
- No additional database to run, learn and back up. The write rate (about 35
  rows per second, in batches) is far below what Postgres handles.
- A window that starts more than 14 days ago in the middle of a day covers that
  whole day. The response says which span was really used (`from`, `to`).
- Beyond roughly ten times this scale, `probes` should be partitioned by day, or
  this decision revisited. Only `internal/monitor/adapters/pg` would change.
