// Package app probes containers, reacts to their events, and reports uptime.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// Store keeps targets and probe results.
type Store interface {
	// Active returns the targets to probe: running or stopped on purpose.
	Active(ctx context.Context) ([]domain.Target, error)
	Target(ctx context.Context, id uuid.UUID) (domain.Target, error)
	// SaveProbes stores one cycle. A result already stored for the slot stays,
	// and a failed probe of a container stopped meanwhile becomes excluded.
	SaveProbes(ctx context.Context, slot time.Time, probes []domain.Probe) error
	Counts(ctx context.Context, id uuid.UUID, w domain.Window) (domain.Counts, error)
	CountsAll(ctx context.Context, w domain.Window) (map[uuid.UUID]domain.Counts, error)
	// RolledUntil is the first day missing from the daily totals.
	RolledUntil(ctx context.Context) (time.Time, error)
	// RollUp adds up every day before until. Instances take turns.
	RollUp(ctx context.Context, until time.Time) error
	Purge(ctx context.Context, probesBefore, daysBefore time.Time) error
	InTx(ctx context.Context, fn func(Tx) error) error
}

// Tx is a transaction on the store.
type Tx interface {
	Begin(ctx context.Context, e contracts.Envelope) (duplicate bool, err error)
	// LockTarget returns an empty target for a container not seen before.
	LockTarget(ctx context.Context, id uuid.UUID) (domain.Target, error)
	SaveTarget(ctx context.Context, t domain.Target) error
	// MarkDown overrides whatever the slot holds.
	MarkDown(ctx context.Context, id uuid.UUID, slot time.Time, reason string) error
	// ExcludeFailures turns failed probes since slot into excluded ones, except
	// those that recorded a crash.
	ExcludeFailures(ctx context.Context, id uuid.UUID, slot time.Time) error
}

// Prober asks a container whether it is healthy.
type Prober interface {
	// Probe returns why the container is unhealthy, or "" when it is fine.
	Probe(ctx context.Context, url string) (latency time.Duration, problem string)
}

// Stats is a container's latest resource usage.
type Stats struct {
	ContainerID uuid.UUID
	OwnerID     uuid.UUID
	CPUPercent  float64
	MemoryBytes float64
}

// StatsSource returns the usage of every running container.
type StatsSource interface {
	Stats(ctx context.Context) ([]Stats, error)
}

// SLA is one container's standing, for the gauges.
type SLA struct {
	ContainerID uuid.UUID
	Uptime      map[string]float64 // percent by window; windows without data are absent
	Breached    bool
}

// Metrics receives what Prometheus exports (FR-MS-05).
type Metrics interface {
	Restarted(id uuid.UUID)
	Cycle(took time.Duration, probes []domain.Probe)
	SetStats([]Stats)
	SetSLA([]SLA)
}

// Config tunes the service.
type Config struct {
	Interval     time.Duration // between probes of one container
	ProbeTimeout time.Duration
}

// Service implements the use cases.
type Service struct {
	store   Store
	prober  Prober
	stats   StatsSource
	log     *slog.Logger
	metrics Metrics
	cfg     Config
	now     func() time.Time
}

// New returns a Service.
func New(store Store, prober Prober, stats StatsSource, log *slog.Logger, m Metrics, cfg Config) *Service {
	return &Service{store, prober, stats, log, m, cfg, time.Now}
}

func (s *Service) slot(t time.Time) time.Time { return t.UTC().Truncate(s.cfg.Interval) }

// HandleEvent applies a container event to the target it is about (FR-MS-04).
func (s *Service) HandleEvent(ctx context.Context, env contracts.Envelope) error {
	e, err := contracts.Decode[contracts.ContainerEvent](env)
	if err != nil {
		return err
	}
	ctx = observability.WithContainerID(ctx, e.ContainerID.String())
	var effect domain.Effect
	err = s.store.InTx(ctx, func(tx Tx) error {
		if dup, err := tx.Begin(ctx, env); err != nil || dup {
			return err
		}
		t, err := tx.LockTarget(ctx, e.ContainerID)
		if err != nil {
			return err
		}
		effect = t.Apply(e)
		if err := tx.SaveTarget(ctx, t); err != nil {
			return err
		}
		switch {
		case effect.DownReason != "":
			return tx.MarkDown(ctx, t.ContainerID, s.slot(e.OccurredAt), effect.DownReason)
		case effect.StoppedOnPurpose:
			return tx.ExcludeFailures(ctx, t.ContainerID, s.slot(e.OccurredAt))
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("apply %s event: %w", e.Kind, err)
	}
	if effect.DownReason != "" {
		s.log.WarnContext(ctx, "container went down", "reason", effect.DownReason)
	}
	if effect.Restarted {
		s.metrics.Restarted(e.ContainerID)
	}
	return nil
}

// RunProbes probes at every multiple of the interval until ctx is cancelled.
func (s *Service) RunProbes(ctx context.Context) error {
	var last time.Time
	for {
		slot := s.slot(s.now()).Add(s.cfg.Interval)
		if !slot.After(last) { // the timer went off a moment early
			slot = last.Add(s.cfg.Interval)
		}
		last = slot
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(slot.Sub(s.now())):
		}
		if err := s.ProbeAll(ctx, slot); err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "probe cycle failed", "error", err)
		}
	}
}

// ProbeAll records one result per active container for the slot (FR-MS-01, FR-MS-02).
func (s *Service) ProbeAll(ctx context.Context, slot time.Time) error {
	start := time.Now()
	targets, err := s.store.Active(ctx)
	if err != nil {
		return err
	}
	probes := make([]domain.Probe, 0, len(targets))
	var urls []string
	var pending []int // indices into probes that still need an HTTP request
	for _, t := range targets {
		p, needsHTTP, ok := t.Assess()
		if !ok {
			continue
		}
		if needsHTTP {
			pending, urls = append(pending, len(probes)), append(urls, t.ProbeURL)
		}
		probes = append(probes, p)
	}

	// Enough workers to finish within a third of the interval even if every
	// container times out (NFR-04).
	workers := int(3*time.Duration(len(pending))*s.cfg.ProbeTimeout/s.cfg.Interval) + 1
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(workers, len(pending)) {
		wg.Go(func() {
			for i := range jobs {
				p := &probes[pending[i]]
				pctx, cancel := context.WithTimeout(ctx, s.cfg.ProbeTimeout)
				p.Latency, p.Reason = s.prober.Probe(pctx, urls[i])
				cancel()
				if p.Reason != "" {
					p.Result = domain.Down
				}
			}
		})
	}
	for i := range pending {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if ctx.Err() != nil {
		return nil //nolint:nilerr // shutting down: the failures are ours, not the containers'
	}
	if err := s.store.SaveProbes(ctx, slot, probes); err != nil {
		return err
	}
	s.metrics.Cycle(time.Since(start), probes)
	return nil
}

// Report is a container's uptime over a window (FR-MS-03).
type Report struct {
	domain.Range
	Counts      domain.Counts
	SLATarget   float64
	Status      domain.Status
	Downtime    time.Duration
	ErrorBudget time.Duration
}

const defaultWindow = 30 * 24 * time.Hour

// Uptime reports on a container the caller may access. Zero times mean "the
// last 30 days".
func (s *Service) Uptime(ctx context.Context, caller identity.Caller, id uuid.UUID, from, to time.Time) (Report, error) {
	t, err := s.store.Target(ctx, id)
	if err != nil {
		return Report{}, err
	}
	if !caller.CanAccess(t.OwnerID) {
		return Report{}, domain.ErrNotFound
	}
	now := s.now()
	if to.IsZero() {
		to = now
	}
	if from.IsZero() {
		from = to.Add(-defaultWindow)
	}
	rolled, err := s.store.RolledUntil(ctx)
	if err != nil {
		return Report{}, err
	}
	w, err := domain.NewWindow(from, to, now, rolled)
	if err != nil {
		return Report{}, err
	}
	c, err := s.store.Counts(ctx, id, w)
	if err != nil {
		return Report{}, err
	}
	monthStart, _ := domain.Month(now)
	var month domain.Counts
	if monthStart.Before(now) { // false only in the first instant of a month
		mw, err := domain.NewWindow(monthStart, now, now, rolled)
		if err != nil {
			return Report{}, err
		}
		if month, err = s.store.Counts(ctx, id, mw); err != nil {
			return Report{}, err
		}
	}
	return Report{
		Range: w.Range, Counts: c, SLATarget: t.SLATarget, Status: c.Status(t.SLATarget),
		Downtime: c.Downtime(s.cfg.Interval), ErrorBudget: domain.ErrorBudget(t.SLATarget, now, month.Downtime(s.cfg.Interval)),
	}, nil
}

// slaWindow decides whether an SLA is breached.
const slaWindow = "30d"

var gaugeWindows = map[string]time.Duration{"1h": time.Hour, "24h": 24 * time.Hour, slaWindow: defaultWindow}

// RefreshSLA recomputes the uptime gauges of every active container.
func (s *Service) RefreshSLA(ctx context.Context) error {
	targets, err := s.store.Active(ctx)
	if err != nil {
		return err
	}
	rolled, err := s.store.RolledUntil(ctx)
	if err != nil {
		return err
	}
	now := s.now()
	counts := map[string]map[uuid.UUID]domain.Counts{}
	for name, length := range gaugeWindows {
		w, err := domain.NewWindow(now.Add(-length), now, now, rolled)
		if err != nil {
			return err
		}
		if counts[name], err = s.store.CountsAll(ctx, w); err != nil {
			return err
		}
	}
	out := make([]SLA, len(targets))
	for i, t := range targets {
		out[i] = SLA{ContainerID: t.ContainerID, Uptime: map[string]float64{}}
		for name := range gaugeWindows {
			if up, ok := counts[name][t.ContainerID].Uptime(); ok {
				out[i].Uptime[name] = up
			}
		}
		out[i].Breached = counts[slaWindow][t.ContainerID].Status(t.SLATarget) == domain.Breached
	}
	s.metrics.SetSLA(out)
	return nil
}

// RefreshStats copies CPU and memory use from container-service, because the
// monitor has no access to Docker.
func (s *Service) RefreshStats(ctx context.Context) error {
	st, err := s.stats.Stats(identity.With(ctx, identity.Caller{Role: identity.System}))
	if err != nil {
		return err
	}
	s.metrics.SetStats(st)
	return nil
}

// rollupDelay leaves time for the last events of a day to arrive.
const rollupDelay = 10 * time.Minute

// Rollup adds up finished days and deletes what is past its retention.
func (s *Service) Rollup(ctx context.Context) error {
	today := s.now().Add(-rollupDelay).UTC().Truncate(24 * time.Hour)
	if err := s.store.RollUp(ctx, today); err != nil {
		return err
	}
	rolled, err := s.store.RolledUntil(ctx)
	if err != nil {
		return err
	}
	if rolled.Before(today) {
		return errors.New("the daily totals are behind; raw probes are kept until they catch up")
	}
	return s.store.Purge(ctx, today.AddDate(0, 0, -domain.RawDays), today.AddDate(0, 0, -domain.DailyDays))
}
