package domain

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

func event(kind contracts.EventKind, at int, change func(*contracts.ContainerEvent)) contracts.ContainerEvent {
	e := contracts.ContainerEvent{
		Kind: kind, ContainerID: uuid.MustParse("0192f6c4-0000-7000-8000-000000000001"), State: "RUNNING", Host: "cms-1",
		HealthPath: "/ok", HealthPort: 80, SLATarget: 99.5, Health: "none", OccurredAt: time.Unix(int64(at), 0),
	}
	if change != nil {
		change(&e)
	}
	return e
}

func TestApplyAndAssess_FR_MS_01_FR_MS_02_FR_MS_04(t *testing.T) {
	health := func(h string) func(*contracts.ContainerEvent) {
		return func(e *contracts.ContainerEvent) { e.Health = h }
	}
	detail := func(d string) func(*contracts.ContainerEvent) {
		return func(e *contracts.ContainerEvent) { e.Detail = d }
	}
	noPath := func(e *contracts.ContainerEvent) { e.HealthPort = 0 }
	created, started := event("created", 1, nil), event("started", 2, nil)
	tests := []struct {
		name   string
		events []contracts.ContainerEvent
		effect Effect // of the last event
		result Result // "" when not probed
		http   bool
	}{
		{"created only", []contracts.ContainerEvent{created}, Effect{}, "", false},
		{"running, health path", []contracts.ContainerEvent{created, started}, Effect{}, Up, true},
		{"running, no health path", []contracts.ContainerEvent{created, event("started", 2, noPath)}, Effect{}, Up, false},
		{"started is enough", []contracts.ContainerEvent{started}, Effect{}, Up, true},
		{"docker says healthy", []contracts.ContainerEvent{started, event("health_changed", 3, health("healthy"))}, Effect{}, Up, false},
		{"docker says unhealthy", []contracts.ContainerEvent{started, event("health_changed", 3, health("unhealthy"))}, Effect{}, Down, false},
		{"docker says starting", []contracts.ContainerEvent{event("started", 2, health("starting"))}, Effect{}, Excluded, false},
		{"stopped by the user", []contracts.ContainerEvent{started, event("stopped", 3, nil)}, Effect{StoppedOnPurpose: true}, Excluded, false},
		{"started again", []contracts.ContainerEvent{started, event("stopped", 3, nil), event("started", 4, nil)}, Effect{}, Up, true},
		{"crashed", []contracts.ContainerEvent{started, event("died", 3, nil)}, Effect{DownReason: "died"}, Down, false},
		{"restarted after a crash", []contracts.ContainerEvent{started, event("died", 3, nil), event("started", 4, nil)}, Effect{Restarted: true}, Up, true},
		{"restarted by the user", []contracts.ContainerEvent{started, event("started", 4, nil)}, Effect{}, Up, true},
		{"oom", []contracts.ContainerEvent{started, event("oom", 3, nil)}, Effect{DownReason: "oom"}, Up, true},
		{"died before it ever ran", []contracts.ContainerEvent{created, event("died", 3, nil)}, Effect{}, "", false},
		{"removed", []contracts.ContainerEvent{started, event("removed", 3, nil)}, Effect{}, "", false},
		{"vanished", []contracts.ContainerEvent{started, event("drift_detected", 3, detail("missing"))}, Effect{}, Down, false},
		{"started behind the user's back", []contracts.ContainerEvent{started, event("stopped", 3, nil), event("drift_detected", 4, detail("running"))}, Effect{}, Excluded, false},
		{"docker start of a stopped container", []contracts.ContainerEvent{started, event("stopped", 3, nil), event("started", 4, func(e *contracts.ContainerEvent) { e.State = "STOPPED" })}, Effect{}, Excluded, false},
		{"old event again", []contracts.ContainerEvent{started, event("stopped", 3, nil), event("died", 2, nil)}, Effect{}, Excluded, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tg Target
			var got Effect
			for _, e := range tt.events {
				got = tg.Apply(e)
			}
			require.Equal(t, tt.effect, got)
			p, http, ok := tg.Assess()
			require.Equal(t, tt.result != "", ok)
			require.Equal(t, tt.http, http)
			if ok {
				require.Equal(t, tt.result, p.Result)
				require.Equal(t, tt.result == Up, p.Reason == "")
			}
		})
	}
	var tg Target
	tg.Apply(started)
	require.Equal(t, "http://cms-1:80/ok", tg.ProbeURL)
}

func TestUptime_FR_MS_03(t *testing.T) {
	const interval = 15 * time.Second
	tests := []struct {
		name    string
		c       Counts
		percent float64
		status  Status
		minutes float64
	}{
		{"no probes", Counts{}, 0, NoData, 0},
		{"only excluded", Counts{Excluded: 500}, 0, NoData, 0},
		{"all up", Counts{Up: 5760}, 100, Met, 0},
		{"all down", Counts{Down: 4}, 0, Breached, 1},
		// 30 days of 15 s probes are 172 800; 99.5% allows 864 down = 216 min = 3 h 36 min.
		{"exactly 99.5%", Counts{Up: 171936, Down: 864}, 99.5, Met, 216},
		{"one probe below", Counts{Up: 171935, Down: 865}, 99.49942, Breached, 216.25},
		{"excluded does not count", Counts{Up: 199, Down: 1, Excluded: 10000}, 99.5, Met, 0.25},
		{"by hand: 5743 of 5760", Counts{Up: 5743, Down: 17}, 99.70486, Met, 4.25},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := tt.c.Uptime()
			require.Equal(t, tt.status != NoData, ok)
			require.InDelta(t, tt.percent, got, 0.0001)
			require.Equal(t, tt.status, tt.c.Status(99.5))
			require.InDelta(t, tt.minutes, tt.c.Downtime(interval).Minutes(), 0)
		})
	}
}

func TestErrorBudget_FR_MS_03(t *testing.T) {
	dec := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)
	require.InDelta(t, 223.2, ErrorBudget(99.5, dec, 0).Minutes(), 0.001, "0.5% of 31 days")
	require.InDelta(t, 23.2, ErrorBudget(99.5, dec, 200*time.Minute).Minutes(), 0.001)
	require.Negative(t, ErrorBudget(99.5, dec, 300*time.Minute))
	require.InDelta(t, 201.6, ErrorBudget(99.5, time.Date(2027, 2, 28, 23, 59, 0, 0, time.UTC), 0).Minutes(), 0.001, "28 days")
	from, to := Month(time.Date(2027, 1, 1, 0, 30, 0, 0, time.FixedZone("", 3600)))
	require.Equal(t, "2026-12-01 2027-01-01", from.Format(time.DateOnly)+" "+to.Format(time.DateOnly), "months are in UTC")
}

func TestNewWindow_FR_MS_03(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse("2006-01-02 15:04", s)
		require.NoError(t, err)
		return v
	}
	now, rolled := at("2026-12-20 10:00"), at("2026-12-20 00:00")
	r := func(a, b string) Range { return Range{at(a), at(b)} }
	tests := []struct {
		name                   string
		from, to, rolled       time.Time
		daily, before, after   Range
		effectiveFrom, effecTo time.Time
	}{
		{name: "last hour", from: at("2026-12-20 09:00"), to: now, before: r("2026-12-20 09:00", "2026-12-20 10:00")},
		{
			name: "last 24 hours", from: at("2026-12-19 10:00"), to: now,
			before: r("2026-12-19 10:00", "2026-12-20 10:00"),
		},
		{
			name: "a week", from: at("2026-12-13 10:00"), to: now,
			before: r("2026-12-13 10:00", "2026-12-14 00:00"), daily: r("2026-12-14 00:00", "2026-12-20 00:00"), after: r("2026-12-20 00:00", "2026-12-20 10:00"),
		},
		{
			name: "30 days: the first day is only known as a whole", from: at("2026-11-20 10:00"), to: now,
			daily: r("2026-11-20 00:00", "2026-12-20 00:00"), after: r("2026-12-20 00:00", "2026-12-20 10:00"), effectiveFrom: at("2026-11-20 00:00"),
		},
		{
			name: "rollup is late", from: at("2026-12-17 00:00"), to: now, rolled: at("2026-12-19 00:00"),
			daily: r("2026-12-17 00:00", "2026-12-19 00:00"), after: r("2026-12-19 00:00", "2026-12-20 10:00"),
		},
		{
			name: "nothing rolled up yet", from: at("2026-12-10 05:00"), to: now, rolled: at("2026-12-01 00:00"),
			before: r("2026-12-10 05:00", "2026-12-20 10:00"),
		},
		{
			name: "inside one old day", from: at("2026-11-01 05:00"), to: at("2026-11-01 06:00"),
			daily: r("2026-11-01 00:00", "2026-11-02 00:00"), effectiveFrom: at("2026-11-01 00:00"), effecTo: at("2026-11-02 00:00"),
		},
		{
			name: "the future is cut off", from: at("2026-12-20 00:00"), to: at("2027-01-01 00:00"),
			before: r("2026-12-20 00:00", "2026-12-20 10:00"), effecTo: now,
		},
		{
			name: "so is the distant past", from: at("2020-01-01 00:00"), to: at("2026-12-20 00:00"),
			daily: r("2025-11-15 00:00", "2026-12-20 00:00"), effectiveFrom: at("2025-11-15 00:00"),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.rolled.IsZero() {
				tt.rolled = rolled
			}
			if tt.effectiveFrom.IsZero() {
				tt.effectiveFrom = tt.from
			}
			if tt.effecTo.IsZero() {
				tt.effecTo = tt.to
			}
			w, err := NewWindow(tt.from, tt.to, now, tt.rolled)
			require.NoError(t, err)
			require.Equal(t, Window{Range: Range{tt.effectiveFrom, tt.effecTo}, Daily: tt.daily, Before: tt.before, After: tt.after}, w)
			total := w.Daily.To.Sub(w.Daily.From) + w.Before.To.Sub(w.Before.From) + w.After.To.Sub(w.After.From)
			require.Equal(t, w.To.Sub(w.From), total, "the parts add up to the whole")
		})
	}
	_, err := NewWindow(now, now, now, rolled)
	require.Error(t, err)
	_, err = NewWindow(now.Add(time.Hour), now.Add(2*time.Hour), now, rolled)
	require.Error(t, err)
}
