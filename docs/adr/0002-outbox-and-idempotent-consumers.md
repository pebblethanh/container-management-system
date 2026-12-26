# 0002. Transactional outbox and idempotent consumers

**Context.** A service must change its database *and* send a message. Doing one
after the other loses the message, or sends one for a change that was rolled
back, when the process dies in between.

**Decision.**
- Messages are inserted into an `outbox` table in the same transaction as the
  change. A relay sends them to Kafka in order and then marks them. A Postgres
  advisory lock keeps it to one relay per database; `LISTEN/NOTIFY` wakes it, so
  there is no polling delay.
- Delivery is therefore *at least once*. Every consumer records the message ID
  in `processed_messages` in the transaction that handles it. A duplicate
  command changes nothing, but its stored reply is sent again, because the
  first one may be what got lost.
- Offsets are committed after the database transaction, and only up to the
  oldest unfinished message. Messages with the same key are handled in order,
  those with different keys in parallel.
- After 5 failed attempts a message goes to `<topic>.dlq`. A database outage is
  not the message's fault and is retried without limit.

**Consequences.** Kafka can be down without losing or refusing anything
(NFR-06). Docker calls are not covered by the transaction, so they are written
to be repeatable: a container's name is derived from its ID, and creating it
twice finds the first one.
