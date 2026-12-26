// Package pg stores targets, probes and daily totals in Postgres.
package pg

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/pg/sqlcgen"
	"github.com/frozenlake208/container-management-system/internal/monitor/app"
	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/idempotency"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

const day = 24 * time.Hour

// Store implements app.Store.
type Store struct {
	db *pgxpool.Pool
	q  *sqlcgen.Queries
}

// New returns a Store on db.
func New(db *pgxpool.Pool) *Store { return &Store{db, sqlcgen.New(db)} }

func toTarget(r sqlcgen.Target) domain.Target {
	return domain.Target{
		ContainerID: r.ContainerID, OwnerID: r.OwnerID, Expected: domain.Expectation(r.Expected), Running: r.Running,
		Health: r.Health, ProbeURL: r.ProbeUrl, SLATarget: r.SlaTarget, EventAt: r.EventAt,
	}
}

// Active implements app.Store.
func (s *Store) Active(ctx context.Context) ([]domain.Target, error) {
	rows, err := s.q.ActiveTargets(ctx)
	if err != nil {
		return nil, fmt.Errorf("list targets: %w", err)
	}
	out := make([]domain.Target, len(rows))
	for i, r := range rows {
		out[i] = toTarget(r)
	}
	return out, nil
}

// Target implements app.Store.
func (s *Store) Target(ctx context.Context, id uuid.UUID) (domain.Target, error) {
	r, err := s.q.GetTarget(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Target{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Target{}, fmt.Errorf("load target: %w", err)
	}
	return toTarget(r), nil
}

// SaveProbes implements app.Store.
func (s *Store) SaveProbes(ctx context.Context, slot time.Time, probes []domain.Probe) error {
	if len(probes) == 0 {
		return nil
	}
	p := sqlcgen.InsertProbesParams{ProbedAt: slot}
	for _, x := range probes {
		ms := int32(-1)
		if x.Latency > 0 {
			ms = int32(x.Latency.Milliseconds()) //nolint:gosec // bounded by the probe timeout
		}
		p.ContainerIds = append(p.ContainerIds, x.ContainerID)
		p.Results = append(p.Results, string(x.Result))
		p.LatenciesMs = append(p.LatenciesMs, ms)
		p.Reasons = append(p.Reasons, x.Reason)
	}
	if err := s.q.InsertProbes(ctx, p); err != nil {
		return fmt.Errorf("store probes: %w", err)
	}
	return nil
}

// Counts implements app.Store.
func (s *Store) Counts(ctx context.Context, id uuid.UUID, w domain.Window) (domain.Counts, error) {
	r, err := s.q.Counts(ctx, sqlcgen.CountsParams{
		ContainerID: id, DailyFrom: w.Daily.From, DailyTo: w.Daily.To,
		BeforeFrom: w.Before.From, BeforeTo: w.Before.To, AfterFrom: w.After.From, AfterTo: w.After.To,
	})
	if err != nil {
		return domain.Counts{}, fmt.Errorf("count probes: %w", err)
	}
	return domain.Counts(r), nil
}

// CountsAll implements app.Store.
func (s *Store) CountsAll(ctx context.Context, w domain.Window) (map[uuid.UUID]domain.Counts, error) {
	rows, err := s.q.CountsAll(ctx, sqlcgen.CountsAllParams{
		DailyFrom: w.Daily.From, DailyTo: w.Daily.To,
		BeforeFrom: w.Before.From, BeforeTo: w.Before.To, AfterFrom: w.After.From, AfterTo: w.After.To,
	})
	if err != nil {
		return nil, fmt.Errorf("count probes: %w", err)
	}
	out := make(map[uuid.UUID]domain.Counts, len(rows))
	for _, r := range rows {
		out[r.ContainerID] = domain.Counts{Up: r.Up, Down: r.Down, Excluded: r.Excluded}
	}
	return out, nil
}

// RolledUntil implements app.Store.
func (s *Store) RolledUntil(ctx context.Context) (time.Time, error) { return rolledUntil(ctx, s.q) }

func rolledUntil(ctx context.Context, q *sqlcgen.Queries) (time.Time, error) {
	last, err := q.LastRolledDay(ctx)
	if err == nil {
		return last.Add(day), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, fmt.Errorf("load rollup progress: %w", err)
	}
	first, err := q.FirstProbe(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("find the first probe: %w", err)
	}
	return first.UTC().Truncate(day), nil
}

// RollUp implements app.Store.
func (s *Store) RollUp(ctx context.Context, until time.Time) error {
	for {
		more := false
		err := pgx.BeginFunc(ctx, s.db, func(t pgx.Tx) error {
			q := s.q.WithTx(t)
			if err := q.LockRollup(ctx); err != nil {
				return err
			}
			next, err := rolledUntil(ctx, q)
			if err != nil || !next.Before(until) {
				return err
			}
			if err := q.RollUpDay(ctx, sqlcgen.RollUpDayParams{Day: next, FromTime: next, ToTime: next.Add(day)}); err != nil {
				return err
			}
			more = next.Add(day).Before(until)
			return q.SetRolledDay(ctx, next)
		})
		if err != nil {
			return fmt.Errorf("roll up probes: %w", err)
		}
		if !more {
			return nil
		}
	}
}

// Purge implements app.Store.
func (s *Store) Purge(ctx context.Context, probesBefore, daysBefore time.Time) error {
	if err := s.q.PurgeProbes(ctx, probesBefore); err != nil {
		return fmt.Errorf("purge probes: %w", err)
	}
	if err := s.q.PurgeDays(ctx, daysBefore); err != nil {
		return fmt.Errorf("purge daily totals: %w", err)
	}
	return nil
}

// InTx implements app.Store.
func (s *Store) InTx(ctx context.Context, fn func(app.Tx) error) error {
	return pgutil.InTx(ctx, s.db, func(t pgx.Tx) error { return fn(&tx{t, s.q.WithTx(t)}) })
}

type tx struct {
	tx pgx.Tx
	q  *sqlcgen.Queries
}

func (t *tx) Begin(ctx context.Context, e contracts.Envelope) (bool, error) {
	return idempotency.Begin(ctx, t.tx, e)
}

func (t *tx) LockTarget(ctx context.Context, id uuid.UUID) (domain.Target, error) {
	r, err := t.q.LockTarget(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Target{}, nil
	}
	if err != nil {
		return domain.Target{}, fmt.Errorf("lock target: %w", err)
	}
	return toTarget(r), nil
}

func (t *tx) SaveTarget(ctx context.Context, x domain.Target) error {
	if err := t.q.SaveTarget(ctx, sqlcgen.SaveTargetParams{
		ContainerID: x.ContainerID, OwnerID: x.OwnerID, Expected: string(x.Expected), Running: x.Running,
		Health: x.Health, ProbeUrl: x.ProbeURL, SlaTarget: x.SLATarget, EventAt: x.EventAt,
	}); err != nil {
		return fmt.Errorf("save target: %w", err)
	}
	return nil
}

func (t *tx) MarkDown(ctx context.Context, id uuid.UUID, slot time.Time, reason string) error {
	if err := t.q.MarkDown(ctx, sqlcgen.MarkDownParams{ContainerID: id, ProbedAt: slot, Reason: &reason}); err != nil {
		return fmt.Errorf("mark down: %w", err)
	}
	return nil
}

func (t *tx) ExcludeFailures(ctx context.Context, id uuid.UUID, slot time.Time) error {
	if err := t.q.ExcludeFailures(ctx, sqlcgen.ExcludeFailuresParams{ContainerID: id, ProbedAt: slot}); err != nil {
		return fmt.Errorf("exclude failures: %w", err)
	}
	return nil
}
