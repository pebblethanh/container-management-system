-- name: Authenticate :one
SELECT k.id AS key_id, u.id, u.email, u.role, u.created_at
FROM api_keys k JOIN users u ON u.id = k.user_id
WHERE k.key_hash = $1 AND k.revoked_at IS NULL;

-- name: GetQuota :one
SELECT * FROM quotas WHERE user_id = $1;

-- name: LockQuota :one
SELECT * FROM quotas WHERE user_id = $1 FOR UPDATE;

-- name: Usage :one
SELECT count(*)::int AS containers, coalesce(sum(cpu_millis), 0)::bigint AS cpu_millis, coalesce(sum(memory_mib), 0)::bigint AS memory_mib
FROM reservations WHERE user_id = $1 AND status = 'held';

-- name: UpdateQuota :execrows
UPDATE quotas SET max_containers = $2, max_cpu_millis = $3, max_memory_mib = $4 WHERE user_id = $1;

-- name: InsertUser :one
INSERT INTO users (id, email, role) VALUES ($1, $2, $3) RETURNING created_at;

-- name: InsertQuota :exec
INSERT INTO quotas (user_id, max_containers, max_cpu_millis, max_memory_mib) VALUES ($1, $2, $3, $4);

-- name: InsertKey :execrows
INSERT INTO api_keys (id, user_id, key_hash, prefix)
SELECT sqlc.arg(id), u.id, sqlc.arg(key_hash), sqlc.arg(prefix) FROM users u WHERE u.id = sqlc.arg(user_id);

-- name: RevokeKey :execrows
UPDATE api_keys SET revoked_at = coalesce(revoked_at, now()) WHERE id = $1 AND user_id = $2;

-- name: HasOperator :one
SELECT EXISTS (SELECT 1 FROM users WHERE role = 'operator');

-- name: ReservationStatus :one
SELECT status FROM reservations WHERE saga_id = $1;

-- name: InsertReservation :exec
INSERT INTO reservations (saga_id, user_id, cpu_millis, memory_mib, status) VALUES ($1, $2, $3, $4, 'held');

-- name: ReleaseReservation :exec
INSERT INTO reservations (saga_id, user_id, cpu_millis, memory_mib, status)
SELECT sqlc.arg(saga_id), u.id, 0, 0, 'released' FROM users u WHERE u.id = sqlc.arg(user_id)
ON CONFLICT (saga_id) DO UPDATE SET status = 'released';
