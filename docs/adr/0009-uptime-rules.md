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
  `for: 5m` on the breach. Both cannot hold. The deadline matters more to a user
  than the rule's wording, so **the rule departs from the PRD: `for: 3m30s`**.
  At worst the breach shows after 67 s: missed crash event, so next probe and its
  timeout (17 s), gauge refresh (30 s), scrape (5 s), rule evaluation (15 s). That
  leaves the alert at 4 min 37 s, or 4 min 47 s with Alertmanager's grouping.
  `for: 4m` would miss the deadline in that case. Measured in
  [results.md](../results.md).
- That deadline counts from the breach. A container with a long good record still
  has its error budget to use up first (see above), so a second alert that the
  PRD does not have, `ContainerDown`, reports every container whose probes have
  failed for a minute. It is a warning; a missed SLA is critical. A container that
  its user stopped, or that is still starting, does not raise it.
