# 0008. When a saga retries, undoes, or gives up

**Context.** The PRD gives the steps and their undo, but leaves open what happens
when a step times out, when a delete fails half-way, and when the undo fails.

**Decision.**
- **A step that timed out is undone as well.** Its command may still be carried
  out later. Undo commands leave a mark, so a command that arrives after its own
  undo does nothing.
- **A step's time starts when its command is sent**, not when it is written to
  the outbox. During a Kafka outage requests wait and are carried out afterwards,
  instead of being undone, and undo attempts are not used up.
- **Deletes go forward.** Once a container is being removed there is no way back
  to "running", so removal is retried without limit while Docker is merely
  unavailable. Only if Docker definitely refuses 10 times is the previous state
  restored and the saga ended `COMPENSATED`. Releasing the quota is retried for
  ever: the container is already gone.
- **Undo is retried** after 1, 2, 4 … 60 s, 10 times. After that the saga is
  `FAILED_NEEDS_ATTENTION`, and an alert tells an operator.
- The first failure is the one reported, not a later one caused by it.

**Consequences.** Nothing is left behind without somebody being told. A saga's
status is exactly one of the PRD's: `RUNNING_STEP`, `COMPLETED`, `COMPENSATING`,
`COMPENSATED`, `FAILED_NEEDS_ATTENTION`. `STARTED` is not visible, because the
first command is queued in the transaction that creates the saga.
