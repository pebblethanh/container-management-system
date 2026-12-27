# 0009. What counts as up, down and excluded

**Context.** An uptime figure is only worth something if its rules are explicit.

**Decision.** One probe per container and 15 s slot, in this order:

| Situation | Result |
|---|---|
| Stopped by its user | excluded |
| Should run, but does not (crashed, removed by hand) | down |
| Docker health check says healthy / unhealthy | up / down |
| Docker health check still in its start period | excluded |
| `health_path` answers 2xx or 3xx within 2 s / anything else | up / down |
| Nothing declared, process running | up |

- A crash marks its slot down immediately, even if the slot's probe was fine.
- A probe that failed only because the user was just stopping the container
  becomes excluded.
- No up or down probe in a window means *no data* (`null`), never 100%.
- `sla_breached` looks at the last 30 days; the error budget at the calendar
  month, in UTC, as the PRD says.

**Consequences.**
- A crash shorter than a slot costs a whole slot (15 s): the figure errs on the
  strict side.
- With a target of 99.5%, a container that was up for 30 days breaches only after
  3 h 36 min of downtime; a new one breaches with its first failed probes.
- The PRD wants the alert *within* 5 min of a container going down and also
  `for: 5m` on the breach. Both cannot hold. The rule is kept as specified, so the
  alert fires 5 min after the breach is *seen*, some seconds later than the crash
  (measured in [results.md](../results.md)).
