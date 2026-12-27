-- name: InsertSaga :exec
INSERT INTO sagas (id, type, status, current_step, attempt, outstanding_id, payload, error, container_id, user_id,
                   request_id, deadline_at, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14);

-- name: UpdateSaga :exec
UPDATE sagas SET status = $2, current_step = $3, attempt = $4, outstanding_id = $5, payload = $6, error = $7,
                 deadline_at = $8, updated_at = $9
WHERE id = $1;

-- name: GetSaga :one
SELECT * FROM sagas WHERE id = $1;

-- name: LockSaga :one
SELECT * FROM sagas WHERE id = $1 FOR UPDATE;

-- name: LockSagaIfFree :one
SELECT * FROM sagas WHERE id = $1 FOR UPDATE SKIP LOCKED;

-- A command that is still in the outbox does not time out: Kafka is down, not
-- the participant. Its time (deadline_at - updated_at) starts when it is sent.
-- name: DueSagas :many
SELECT s.id FROM sagas s LEFT JOIN outbox o ON o.id = s.outstanding_id
WHERE s.status IN ('RUNNING_STEP','COMPENSATING') AND s.deadline_at <= sqlc.arg(now)::timestamptz
  AND (o.id IS NULL OR o.published_at + (s.deadline_at - s.updated_at) <= sqlc.arg(now)::timestamptz)
ORDER BY s.deadline_at LIMIT sqlc.arg(max_rows);

-- name: InsertStep :exec
INSERT INTO saga_steps (saga_id, step, name, direction, status, command, attempt, started_at)
VALUES ($1, $2, $3, $4, 'STARTED', $5, $6, $7);

-- name: FinishStep :exec
UPDATE saga_steps SET status = $2, reply = $3, error = $4, finished_at = clock_timestamp()
WHERE saga_id = $1 AND finished_at IS NULL;

-- name: ListSteps :many
SELECT step, name, direction, status, coalesce(error, '')::text AS error, attempt, started_at, finished_at
FROM saga_steps WHERE saga_id = $1 ORDER BY id;

-- name: ClaimKey :execrows
INSERT INTO idempotency_keys AS k (user_id, key, request_hash, saga_id) VALUES ($1, $2, $3, $4)
ON CONFLICT (user_id, key) DO UPDATE SET request_hash = excluded.request_hash, saga_id = excluded.saga_id, created_at = now()
WHERE k.created_at < sqlc.arg(not_before)::timestamptz;

-- name: FindKey :one
SELECT k.request_hash, s.id AS saga_id, s.container_id
FROM idempotency_keys k JOIN sagas s ON s.id = k.saga_id
WHERE k.user_id = $1 AND k.key = $2 AND k.created_at >= sqlc.arg(not_before)::timestamptz;

-- name: PurgeKeys :exec
DELETE FROM idempotency_keys WHERE created_at < $1;

-- name: CountByStatus :many
SELECT type, status, count(*) AS n FROM sagas
WHERE status IN ('RUNNING_STEP','COMPENSATING','FAILED_NEEDS_ATTENTION') GROUP BY type, status;
