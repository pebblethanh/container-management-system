package app

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// Drift kinds.
const (
	DriftMissing    = "missing"     // in the catalog, not in Docker
	DriftNotRunning = "not_running" // should run, does not
	DriftRunning    = "running"     // was stopped on purpose, runs anyway
	DriftOrphan     = "orphan"      // in Docker with a cms label, not in the catalog
)

// orphanGrace is how long a saga gets to remove what a failed create left.
const orphanGrace = 5 * time.Minute

// DriftKinds lists every kind.
var DriftKinds = []string{DriftMissing, DriftNotRunning, DriftRunning, DriftOrphan}

// Metrics receives drift counts.
type Metrics interface {
	DriftDetected(kind string)
	DriftCurrent(counts map[string]int)
}

// driftLog remembers what was reported, so a lasting drift is announced once.
type driftLog struct {
	metrics  Metrics
	reported map[driftKey]bool
}

type driftKey struct {
	id   uuid.UUID
	kind string
}

// Reconcile compares the catalog with Docker and reports differences
// (FR-CS-06). It never starts, stops or deletes a container.
func (s *Service) Reconcile(ctx context.Context) error {
	// The catalog is read first: a container created in between shows up only in
	// Docker, where the orphan check looks it up again.
	active, err := s.store.Active(ctx)
	if err != nil {
		return err
	}
	runtimes, err := s.docker.List(ctx)
	if err != nil {
		return err
	}
	byID := make(map[uuid.UUID]Runtime, len(runtimes))
	for _, r := range runtimes {
		byID[r.ContainerID] = r
	}
	found := map[driftKey]bool{}
	for _, c := range active {
		r, ok := byID[c.ID]
		delete(byID, c.ID)
		if ok && driftOf(c, &r) == "" {
			continue
		}
		kind, err := s.confirm(ctx, c.ID)
		if err != nil {
			return err
		}
		if kind != "" {
			found[driftKey{c.ID, kind}] = true
		}
	}
	for id := range byID {
		orphan, err := s.isOrphan(ctx, id)
		if err != nil {
			return err
		}
		if orphan {
			found[driftKey{id, DriftOrphan}] = true
		}
	}
	s.report(ctx, found)
	return nil
}

func driftOf(c domain.Container, r *Runtime) string {
	switch {
	case c.State != domain.Running && c.State != domain.Stopped:
		return ""
	case r == nil:
		return DriftMissing
	case c.State == domain.Running && !r.Running && !r.Restarting:
		return DriftNotRunning
	case c.State == domain.Stopped && r.Running:
		return DriftRunning
	}
	return ""
}

// confirm looks again while holding the row lock, so a user action that ran
// during the scan is not reported as drift. It records confirmed drift.
func (s *Service) confirm(ctx context.Context, id uuid.UUID) (kind string, err error) {
	ctx = observability.WithContainerID(ctx, id.String())
	err = s.store.InTx(ctx, func(tx Tx) error {
		c, err := tx.Lock(ctx, id)
		if err != nil {
			return err
		}
		var rt *Runtime
		switch r, err := s.docker.Inspect(ctx, c.Host()); {
		case err == nil:
			rt = &r
		case !errors.Is(err, ErrNoContainer):
			return err
		}
		if kind = driftOf(c, rt); kind == "" || s.drift.reported[driftKey{id, kind}] {
			return nil
		}
		if kind == DriftMissing {
			if err := c.To(domain.Failed); err != nil {
				return err
			}
			if err := tx.Update(ctx, c); err != nil {
				return err
			}
		}
		ev := c.Event(contracts.EventDriftDetected, s.now())
		ev.Detail = kind
		return tx.Publish(ctx, ev)
	})
	return kind, err
}

func (s *Service) isOrphan(ctx context.Context, id uuid.UUID) (bool, error) {
	c, err := s.store.Get(ctx, id)
	if errors.Is(err, domain.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	// A saga may still be cleaning up a container that just failed.
	final := c.State == domain.Failed || c.State == domain.Deleted
	return final && s.now().Sub(c.UpdatedAt) > orphanGrace, nil
}

func (s *Service) report(ctx context.Context, found map[driftKey]bool) {
	counts := make(map[string]int, len(DriftKinds))
	for _, k := range DriftKinds {
		counts[k] = 0
	}
	for d := range found {
		counts[d.kind]++
		if !s.drift.reported[d] {
			s.drift.metrics.DriftDetected(d.kind)
			s.log.WarnContext(observability.WithContainerID(ctx, d.id.String()), "drift detected", "kind", d.kind)
		}
	}
	s.drift.reported = found
	s.drift.metrics.DriftCurrent(counts)
}
