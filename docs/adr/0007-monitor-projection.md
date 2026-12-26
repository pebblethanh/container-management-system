# 0007. The monitor builds its own view from events

**Context.** The monitor must know which containers exist, how to probe them and
whether they are *meant* to be running. That is container-service's data.

**Decision.** It consumes `container.events` into a table of its own, `targets`.
Every event carries all the monitor needs, so it never has to ask back. An event
older than the last one applied is ignored. Only current CPU and memory figures
are fetched, over gRPC, because they are worthless a minute later.

**Consequences.**
- Probing continues while container-service is down, which is just when someone
  wants to know what is up.
- A crash is recorded when its event arrives, not at the next probe (FR-MS-04).
- The view lags by the time an event needs, normally a few milliseconds. Where
  that matters, stopping a container, the affected probe is corrected afterwards
  ([0009](0009-uptime-rules.md)).
