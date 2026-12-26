package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

type fake struct {
	targets  map[uuid.UUID]domain.Target
	seen     map[uuid.UUID]bool
	saved    []domain.Probe
	down     []string
	excluded int
	counts   domain.Counts
	rolled   time.Time
	purged   bool
	err      error
}

func (f *fake) Active(context.Context) ([]domain.Target, error) {
	var out []domain.Target
	for _, t := range f.targets {
		out = append(out, t)
	}
	return out, f.err
}

func (f *fake) Target(_ context.Context, id uuid.UUID) (domain.Target, error) {
	t, ok := f.targets[id]
	if !ok {
		return t, domain.ErrNotFound
	}
	return t, f.err
}

func (f *fake) SaveProbes(_ context.Context, _ time.Time, p []domain.Probe) error {
	f.saved = p
	return f.err
}

func (f *fake) Counts(context.Context, uuid.UUID, domain.Window) (domain.Counts, error) {
	return f.counts, f.err
}

func (f *fake) CountsAll(context.Context, domain.Window) (map[uuid.UUID]domain.Counts, error) {
	out := map[uuid.UUID]domain.Counts{}
	for id := range f.targets {
		out[id] = f.counts
	}
	return out, f.err
}
func (f *fake) RolledUntil(context.Context) (time.Time, error) { return f.rolled, f.err }
func (f *fake) RollUp(_ context.Context, until time.Time) error {
	if f.err == nil && !f.rolled.IsZero() {
		f.rolled = until
	}
	return f.err
}
func (f *fake) Purge(context.Context, time.Time, time.Time) error { f.purged = true; return f.err }
func (f *fake) InTx(_ context.Context, fn func(Tx) error) error   { return errors.Join(f.err, fn(f)) }
func (f *fake) SaveTarget(_ context.Context, t domain.Target) error {
	f.targets[t.ContainerID] = t
	return nil
}
func (f *fake) Begin(_ context.Context, e contracts.Envelope) (bool, error) {
	dup := f.seen[e.MessageID]
	f.seen[e.MessageID] = true
	return dup, nil
}

func (f *fake) LockTarget(_ context.Context, id uuid.UUID) (domain.Target, error) {
	return f.targets[id], nil
}

func (f *fake) MarkDown(_ context.Context, _ uuid.UUID, slot time.Time, reason string) error {
	f.down = append(f.down, reason+" "+slot.Format("15:04:05"))
	return nil
}

func (f *fake) ExcludeFailures(context.Context, uuid.UUID, time.Time) error { f.excluded++; return nil }

type prober struct {
	mu       sync.Mutex
	now, max int
	delay    time.Duration
	problem  string
}

func (p *prober) Probe(ctx context.Context, _ string) (time.Duration, string) {
	p.mu.Lock()
	p.now++
	p.max = max(p.max, p.now)
	p.mu.Unlock()
	defer func() { p.mu.Lock(); p.now--; p.mu.Unlock() }()
	select {
	case <-ctx.Done():
		return 0, "timeout"
	case <-time.After(p.delay):
		return time.Millisecond, p.problem
	}
}

type stats struct{ role identity.Role }

func (s *stats) Stats(ctx context.Context) ([]Stats, error) {
	s.role = identity.From(ctx).Role
	return []Stats{{CPUPercent: 5}}, nil
}

type recorder struct {
	restarts, cycles int
	stats            []Stats
	sla              []SLA
}

func (r *recorder) Restarted(uuid.UUID)                 { r.restarts++ }
func (r *recorder) Cycle(time.Duration, []domain.Probe) { r.cycles++ }
func (r *recorder) SetStats(s []Stats)                  { r.stats = s }
func (r *recorder) SetSLA(s []SLA)                      { r.sla = s }

type fixture struct {
	*Service
	f     *fake
	p     *prober
	st    *stats
	m     *recorder
	owner uuid.UUID
}

func setup() *fixture {
	x := &fixture{f: &fake{targets: map[uuid.UUID]domain.Target{}, seen: map[uuid.UUID]bool{}}, p: &prober{}, st: &stats{}, m: &recorder{}, owner: uuid.New()}
	x.Service = New(x.f, x.p, x.st, slog.New(slog.NewTextHandler(io.Discard, nil)), x.m, Config{Interval: 15 * time.Second, ProbeTimeout: 2 * time.Second})
	x.now = func() time.Time { return time.Date(2026, 12, 20, 10, 0, 7, 0, time.UTC) }
	return x
}

func (x *fixture) event(t *testing.T, id uuid.UUID, kind contracts.EventKind, second int) contracts.Envelope {
	t.Helper()
	env, err := contracts.NewEnvelope(contracts.ContainerEvent{
		Kind: kind, ContainerID: id, OwnerID: x.owner, State: "RUNNING", Host: "h", HealthPath: "/", HealthPort: 80, Health: "none",
		SLATarget: 99.5, OccurredAt: time.Date(2026, 12, 20, 9, 0, second, 0, time.UTC),
	}, time.Now())
	require.NoError(t, err)
	require.NoError(t, x.HandleEvent(t.Context(), env))
	return env
}

func TestEvents_FR_MS_04_FR_MS_05(t *testing.T) {
	x := setup()
	id := uuid.New()
	x.event(t, id, contracts.EventStarted, 1)
	died := x.event(t, id, contracts.EventDied, 20)
	require.Equal(t, []string{"died 09:00:15"}, x.f.down, "the slot the crash fell in is down at once")
	x.event(t, id, contracts.EventStarted, 21)
	require.Equal(t, 1, x.m.restarts)
	require.NoError(t, x.HandleEvent(t.Context(), died))
	require.Len(t, x.f.down, 1, "a duplicate changes nothing")
	x.event(t, id, contracts.EventStopped, 40)
	require.Equal(t, 1, x.f.excluded)
	require.Error(t, x.HandleEvent(t.Context(), contracts.Envelope{Type: "Other"}))
	x.f.err = errors.New("db down")
	env := died
	env.MessageID = uuid.New()
	require.ErrorContains(t, x.HandleEvent(t.Context(), env), "db down")
}

func TestProbeAll_FR_MS_01_FR_MS_02(t *testing.T) {
	x := setup()
	up, stopped, dead, pending := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	x.event(t, up, contracts.EventStarted, 1)
	x.event(t, stopped, contracts.EventStarted, 1)
	x.event(t, stopped, contracts.EventStopped, 2)
	x.event(t, dead, contracts.EventStarted, 1)
	x.event(t, dead, contracts.EventDied, 2)
	x.event(t, pending, contracts.EventCreated, 1)
	results := func() map[uuid.UUID]domain.Result {
		require.NoError(t, x.ProbeAll(t.Context(), x.now()))
		out := map[uuid.UUID]domain.Result{}
		for _, p := range x.f.saved {
			out[p.ContainerID] = p.Result
		}
		return out
	}
	require.Equal(t, map[uuid.UUID]domain.Result{up: domain.Up, stopped: domain.Excluded, dead: domain.Down}, results())
	x.p.problem = "status 500"
	require.Equal(t, domain.Down, results()[up])

	x.f.saved = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, x.ProbeAll(ctx, x.now()))
	require.Nil(t, x.f.saved, "a cycle cut short by shutdown is not recorded as downtime")
	require.NoError(t, x.RunProbes(ctx))
	x.f.err = errors.New("db down")
	require.Error(t, x.ProbeAll(t.Context(), x.now()))
}

// Even when every container hangs, a cycle ends within a third of the interval.
func TestProbeCycleIsBounded_NFR_04(t *testing.T) {
	x := setup()
	x.cfg = Config{Interval: 3 * time.Second, ProbeTimeout: 100 * time.Millisecond}
	x.p.delay = time.Hour
	for range 500 {
		id := uuid.New()
		x.f.targets[id] = domain.Target{ContainerID: id, Expected: domain.Running, Running: true, Health: "none", ProbeURL: "http://x"}
	}
	start := time.Now()
	require.NoError(t, x.ProbeAll(t.Context(), x.now()))
	require.Less(t, time.Since(start), 1300*time.Millisecond)
	require.Len(t, x.f.saved, 500)
	require.LessOrEqual(t, x.p.max, 51)
}

func TestUptime_FR_MS_03(t *testing.T) {
	x := setup()
	x.f.rolled = x.now().Truncate(24 * time.Hour)
	id := uuid.New()
	x.event(t, id, contracts.EventStarted, 1)
	x.f.counts = domain.Counts{Up: 199, Down: 4, Excluded: 7}
	caller := identity.Caller{UserID: x.owner, Role: identity.Developer}
	r, err := x.Uptime(t.Context(), caller, id, time.Time{}, time.Time{})
	require.NoError(t, err)
	require.Equal(t, domain.Breached, r.Status)
	require.Equal(t, time.Minute, r.Downtime)
	require.InDelta(t, 223.2-1, r.ErrorBudget.Minutes(), 0.001)
	require.Equal(t, x.now(), r.To)
	require.Equal(t, "2026-11-20", r.From.Format(time.DateOnly))
	_, err = x.Uptime(t.Context(), identity.Caller{UserID: uuid.New(), Role: identity.Developer}, id, time.Time{}, time.Time{})
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = x.Uptime(t.Context(), caller, uuid.New(), time.Time{}, time.Time{})
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = x.Uptime(t.Context(), caller, id, x.now(), x.now().Add(-time.Hour))
	require.Error(t, err)
	x.now = func() time.Time { return time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC) }
	_, err = x.Uptime(t.Context(), caller, id, time.Time{}, time.Time{})
	require.NoError(t, err, "the first instant of a month")
}

func TestGauges_FR_MS_03_FR_MS_05(t *testing.T) {
	x := setup()
	x.f.rolled = x.now()
	id := uuid.New()
	x.event(t, id, contracts.EventStarted, 1)
	require.NoError(t, x.RefreshSLA(t.Context()))
	require.Equal(t, []SLA{{ContainerID: id, Uptime: map[string]float64{}}}, x.m.sla, "no data is neither 100% nor a breach")
	x.f.counts = domain.Counts{Up: 1, Down: 1}
	require.NoError(t, x.RefreshSLA(t.Context()))
	require.Equal(t, []SLA{{ContainerID: id, Uptime: map[string]float64{"1h": 50, "24h": 50, "30d": 50}, Breached: true}}, x.m.sla)
	require.NoError(t, x.RefreshStats(t.Context()))
	require.Equal(t, identity.System, x.st.role)
	require.Len(t, x.m.stats, 1)
	x.f.err = errors.New("db down")
	require.Error(t, x.RefreshSLA(t.Context()))
}

func TestRollup(t *testing.T) {
	x := setup()
	require.ErrorContains(t, x.Rollup(t.Context()), "behind")
	require.False(t, x.f.purged, "raw probes stay until they are added up")
	x.f.rolled = x.now().AddDate(0, 0, -3)
	require.NoError(t, x.Rollup(t.Context()))
	require.True(t, x.f.purged)
	require.Equal(t, "2026-12-20", x.f.rolled.Format(time.DateOnly))
}
