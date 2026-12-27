-- name: ActiveTargets :many
SELECT * FROM targets WHERE expected IN ('running','stopped');

-- name: GetTarget :one
SELECT * FROM targets WHERE container_id = $1;

-- name: LockTarget :one
SELECT * FROM targets WHERE container_id = $1 FOR UPDATE;

-- name: SaveTarget :exec
INSERT INTO targets (container_id, owner_id, expected, running, health, probe_url, sla_target, event_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
ON CONFLICT (container_id) DO UPDATE SET
  owner_id = excluded.owner_id, expected = excluded.expected, running = excluded.running, health = excluded.health,
  probe_url = excluded.probe_url, sla_target = excluded.sla_target, event_at = excluded.event_at;

-- FOR SHARE waits for an event being applied to the same target, so a stop
-- that caused the failure is seen.
-- name: InsertProbes :exec
WITH p AS (
  SELECT unnest(sqlc.arg(container_ids)::uuid[]) AS container_id, unnest(sqlc.arg(results)::text[]) AS result,
         unnest(sqlc.arg(latencies_ms)::int[]) AS latency_ms, unnest(sqlc.arg(reasons)::text[]) AS reason
), t AS (
  SELECT container_id, expected FROM targets WHERE container_id = ANY(sqlc.arg(container_ids)::uuid[])
  ORDER BY container_id FOR SHARE
)
INSERT INTO probes (container_id, probed_at, result, latency_ms, reason)
SELECT p.container_id, sqlc.arg(probed_at)::timestamptz,
       CASE WHEN p.result = 'down' AND t.expected <> 'running' THEN 'excluded' ELSE p.result END,
       NULLIF(p.latency_ms, -1), NULLIF(p.reason, '')
FROM p JOIN t USING (container_id)
ON CONFLICT DO NOTHING;

-- name: MarkDown :exec
INSERT INTO probes (container_id, probed_at, result, reason) VALUES ($1, $2, 'down', $3)
ON CONFLICT (container_id, probed_at) DO UPDATE SET result = 'down', reason = excluded.reason, latency_ms = NULL;

-- name: ExcludeFailures :exec
UPDATE probes SET result = 'excluded', reason = 'stopped by user'
WHERE container_id = $1 AND probed_at >= $2 AND result = 'down' AND reason NOT IN ('died','oom');

-- name: Counts :one
SELECT coalesce(sum(up), 0)::bigint AS up, coalesce(sum(down), 0)::bigint AS down, coalesce(sum(excluded), 0)::bigint AS excluded
FROM (
  SELECT d.up, d.down, d.excluded FROM uptime_daily d
  WHERE d.container_id = sqlc.arg(container_id) AND d.day >= sqlc.arg(daily_from)::date AND d.day < sqlc.arg(daily_to)::date
  UNION ALL
  SELECT count(*) FILTER (WHERE result = 'up'), count(*) FILTER (WHERE result = 'down'), count(*) FILTER (WHERE result = 'excluded')
  FROM probes WHERE container_id = sqlc.arg(container_id)
    AND (probed_at >= sqlc.arg(before_from)::timestamptz AND probed_at < sqlc.arg(before_to)::timestamptz
      OR probed_at >= sqlc.arg(after_from)::timestamptz AND probed_at < sqlc.arg(after_to)::timestamptz)
) parts;

-- name: CountsAll :many
SELECT container_id, sum(up)::bigint AS up, sum(down)::bigint AS down, sum(excluded)::bigint AS excluded
FROM (
  SELECT d.container_id, d.up, d.down, d.excluded FROM uptime_daily d
  WHERE d.day >= sqlc.arg(daily_from)::date AND d.day < sqlc.arg(daily_to)::date
  UNION ALL
  SELECT container_id, count(*) FILTER (WHERE result = 'up'), count(*) FILTER (WHERE result = 'down'), count(*) FILTER (WHERE result = 'excluded')
  FROM probes
  WHERE probed_at >= sqlc.arg(before_from)::timestamptz AND probed_at < sqlc.arg(before_to)::timestamptz
     OR probed_at >= sqlc.arg(after_from)::timestamptz AND probed_at < sqlc.arg(after_to)::timestamptz
  GROUP BY container_id
) parts GROUP BY container_id;

-- name: LastRolledDay :one
SELECT rolled_until FROM rollup_progress;

-- name: FirstProbe :one
SELECT coalesce(min(probed_at), now())::timestamptz FROM probes;

-- name: LockRollup :exec
SELECT pg_advisory_xact_lock(hashtext('uptime-rollup'));

-- name: RollUpDay :exec
INSERT INTO uptime_daily (container_id, day, up, down, excluded)
SELECT container_id, sqlc.arg(day)::date, count(*) FILTER (WHERE result = 'up'), count(*) FILTER (WHERE result = 'down'),
       count(*) FILTER (WHERE result = 'excluded')
FROM probes WHERE probed_at >= sqlc.arg(from_time)::timestamptz AND probed_at < sqlc.arg(to_time)::timestamptz
GROUP BY container_id
ON CONFLICT (container_id, day) DO UPDATE SET up = excluded.up, down = excluded.down, excluded = excluded.excluded;

-- name: SetRolledDay :exec
INSERT INTO rollup_progress (rolled_until) VALUES ($1)
ON CONFLICT (only_row) DO UPDATE SET rolled_until = excluded.rolled_until;

-- name: PurgeProbes :exec
DELETE FROM probes WHERE probed_at < $1;

-- name: PurgeDays :exec
DELETE FROM uptime_daily WHERE day < $1;
