-- name: GetContainer :one
SELECT * FROM containers WHERE id = $1;

-- name: LockContainer :one
SELECT * FROM containers WHERE id = $1 FOR UPDATE;

-- name: ListContainers :many
SELECT * FROM containers
WHERE (sqlc.narg(owner_id)::uuid IS NULL OR owner_id = sqlc.narg(owner_id))
  AND (CASE WHEN sqlc.arg(state)::text = '' THEN state <> 'DELETED' ELSE state = sqlc.arg(state) END)
  AND (sqlc.narg(before_at)::timestamptz IS NULL
       OR (created_at, id) < (sqlc.narg(before_at), sqlc.narg(before_id)::uuid))
ORDER BY created_at DESC, id DESC
LIMIT sqlc.arg(page_limit);

-- name: ActiveContainers :many
SELECT * FROM containers WHERE state IN ('RUNNING','STOPPED');

-- name: NameTaken :one
SELECT EXISTS (
  SELECT 1 FROM containers WHERE owner_id = $1 AND name = $2 AND state NOT IN ('DELETED','FAILED')
    AND NOT (state = 'DELETING' AND previous_state = 'FAILED')
);

-- name: InsertContainer :exec
INSERT INTO containers (id, owner_id, name, image, state, health, cpu_millis, memory_mib, ports, env,
                        health_path, restart_policy, sla_target, created_saga_id)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT (id) DO NOTHING;

-- name: UpdateContainer :exec
UPDATE containers
SET state = $2, previous_state = $3, deleting_saga_id = $4, docker_id = $5, health = $6, ports = $7, updated_at = now()
WHERE id = $1;

-- name: InsertEvent :execrows
INSERT INTO container_events (container_id, type, detail, occurred_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT DO NOTHING;

-- name: LastDockerEvent :one
SELECT coalesce(max(occurred_at), 'epoch')::timestamptz FROM container_events
WHERE type IN ('started','stopped','died','oom','health_changed');

-- name: IsHandled :one
SELECT EXISTS (SELECT 1 FROM processed_messages WHERE message_id = $1);

-- name: ContainerStates :many
SELECT id, owner_id, state FROM containers
WHERE state NOT IN ('DELETED','FAILED') OR (state = 'FAILED' AND updated_at > now() - interval '1 day');
