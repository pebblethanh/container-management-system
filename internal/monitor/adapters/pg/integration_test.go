//go:build integration

package pg_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/monitor/app"
	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
	"github.com/frozenlake208/container-management-system/internal/testutil"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

const interval = 15 * time.Second

func target(id uuid.UUID, exp domain.Expectation) domain.Target {
	return domain.Target{ContainerID: id, OwnerID: uuid.New(), Expected: exp, Running: exp == domain.Running, Health: "none", SLATarget: 99.5, EventAt: time.Now().UTC().Truncate(time.Microsecond)}
}

func save(t *testing.T, s *pg.Store, tg domain.Target) {
	t.Helper()
	require.NoError(t, s.InTx(t.Context(), func(tx app.Tx) error { return tx.SaveTarget(t.Context(), tg) }))
}

// The same window gives the same answer from raw probes and from daily totals.
func TestWindowsAcrossRollup_FR_MS_03(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "monitor")
	s, ctx := pg.New(db), t.Context()
	id, other := uuid.New(), uuid.New()
	today := time.Now().UTC().Truncate(24 * time.Hour)
	now := today.Add(10 * time.Hour)
	// 20 days of probes: every 200th is down, every 50th excluded.
	for _, c := range []uuid.UUID{id, other} {
		_, err := db.Exec(ctx, `INSERT INTO probes SELECT $1, ts, CASE WHEN n % 200 = 0 THEN 'down' WHEN n % 50 = 0 THEN 'excluded' ELSE 'up' END, 3, NULL
			FROM generate_series($2::timestamptz, $3::timestamptz - interval '15 seconds', interval '15 seconds') WITH ORDINALITY g(ts, n)`,
			c, today.AddDate(0, 0, -20), now)
		require.NoError(t, err)
	}
	const total = 20*5760 + 10*240
	want := domain.Counts{Down: total / 200, Excluded: total/50 - total/200, Up: total - total/50}

	count := func(from, to time.Time) domain.Counts {
		t.Helper()
		rolled, err := s.RolledUntil(ctx)
		require.NoError(t, err)
		w, err := domain.NewWindow(from, to, now, rolled)
		require.NoError(t, err)
		c, err := s.Counts(ctx, id, w)
		require.NoError(t, err)
		all, err := s.CountsAll(ctx, w)
		require.NoError(t, err)
		require.Equal(t, c, all[id])
		require.Equal(t, c, all[other])
		return c
	}
	partial := [2]time.Time{today.AddDate(0, 0, -9).Add(5 * time.Hour), today.AddDate(0, 0, -2).Add(7 * time.Hour)}
	before := count(partial[0], partial[1])
	require.Equal(t, want, count(now.AddDate(0, 0, -30), now))

	require.NoError(t, s.RollUp(ctx, today))
	require.NoError(t, s.RollUp(ctx, today), "running it again is harmless")
	rolled, err := s.RolledUntil(ctx)
	require.NoError(t, err)
	require.Equal(t, today, rolled.UTC())
	var days int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM uptime_daily`).Scan(&days))
	require.Equal(t, 40, days)
	require.Equal(t, want, count(now.AddDate(0, 0, -30), now))
	require.Equal(t, before, count(partial[0], partial[1]))

	require.NoError(t, s.Purge(ctx, today.AddDate(0, 0, -domain.RawDays), today.AddDate(0, 0, -domain.DailyDays)))
	require.Equal(t, want, count(now.AddDate(0, 0, -30), now), "still right after raw probes are deleted")
	require.Equal(t, before, count(partial[0], partial[1]))
	c, err := s.Counts(ctx, uuid.New(), domain.Window{})
	require.NoError(t, err)
	require.Zero(t, c)
}

func TestProbeRows_FR_MS_02_FR_MS_04(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "monitor")
	s, ctx := pg.New(db), t.Context()
	run, stop := uuid.New(), uuid.New()
	save(t, s, target(run, domain.Running))
	save(t, s, target(stop, domain.Stopped))
	slot := time.Now().UTC().Truncate(interval)
	get := func(id uuid.UUID, at time.Time) (result string, reason *string) {
		require.NoError(t, db.QueryRow(ctx, `SELECT result, reason FROM probes WHERE container_id = $1 AND probed_at = $2`, id, at).Scan(&result, &reason))
		return result, reason
	}

	// A crash recorded first is not overwritten by the regular probe of its slot …
	require.NoError(t, s.InTx(ctx, func(tx app.Tx) error { return tx.MarkDown(ctx, run, slot, "died") }))
	probes := []domain.Probe{{ContainerID: run, Result: domain.Up, Latency: 3 * time.Millisecond}, {ContainerID: stop, Result: domain.Down, Reason: "connection refused"}}
	require.NoError(t, s.SaveProbes(ctx, slot, probes))
	res, reason := get(run, slot)
	require.Equal(t, "down died", res+" "+*reason)
	// … and a probe that failed because the user stopped the container is excluded.
	res, _ = get(stop, slot)
	require.Equal(t, "excluded", res)

	next := slot.Add(interval)
	require.NoError(t, s.SaveProbes(ctx, next, probes))
	require.NoError(t, s.SaveProbes(ctx, next, probes), "one row per container and slot")
	res, reason = get(run, next)
	require.Equal(t, "up", res)
	require.Nil(t, reason)
	require.NoError(t, s.InTx(ctx, func(tx app.Tx) error { return tx.MarkDown(ctx, run, next, "oom") }))
	res, _ = get(run, next)
	require.Equal(t, "down", res, "a crash later in the slot does overwrite it")

	later := next.Add(interval)
	probes[0] = domain.Probe{ContainerID: run, Result: domain.Down, Reason: "connection refused"}
	require.NoError(t, s.SaveProbes(ctx, later, probes[:1]))
	require.NoError(t, s.InTx(ctx, func(tx app.Tx) error { return tx.ExcludeFailures(ctx, run, slot) }))
	res, _ = get(run, later)
	require.Equal(t, "excluded", res, "the stop event arrived after the failed probe")
	res, _ = get(run, next)
	require.Equal(t, "down", res, "a crash stays a crash")
	require.NoError(t, s.SaveProbes(ctx, later, nil))
}

func TestTargets(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "monitor")
	s, ctx := pg.New(db), t.Context()
	for _, e := range []domain.Expectation{domain.Pending, domain.Running, domain.Stopped, domain.Removed} {
		tg := target(uuid.New(), e)
		save(t, s, tg)
		got, err := s.Target(ctx, tg.ContainerID)
		require.NoError(t, err)
		got.EventAt = got.EventAt.UTC()
		require.Equal(t, tg, got)
	}
	active, err := s.Active(ctx)
	require.NoError(t, err)
	require.Len(t, active, 2)
	_, err = s.Target(ctx, uuid.New())
	require.ErrorIs(t, err, domain.ErrNotFound)
	env, err := contracts.NewEnvelope(contracts.ContainerEvent{}, time.Now())
	require.NoError(t, err)
	for _, dup := range []bool{false, true} {
		require.NoError(t, s.InTx(ctx, func(tx app.Tx) error {
			got, err := tx.Begin(ctx, env)
			require.Equal(t, dup, got)
			return err
		}))
	}
}
