package app

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Stats is a container's resource use. 100% CPU is one full core.
type Stats struct {
	ContainerID uuid.UUID
	OwnerID     uuid.UUID
	CPUPercent  float64
	Sample
}

// statsCache holds the last sample of every running container. Docker needs two
// readings to compute CPU use, so reads are served from here rather than making
// each request wait for a second one.
type statsCache struct {
	mu     sync.RWMutex
	latest map[uuid.UUID]Stats
}

func (c *statsCache) get(id uuid.UUID) (Stats, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	st, ok := c.latest[id]
	return st, ok
}

func (c *statsCache) forget(id uuid.UUID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.latest, id)
}

func (c *statsCache) put(id, owner uuid.UUID, s Sample) Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := Stats{ContainerID: id, OwnerID: owner, Sample: s}
	if prev, ok := c.latest[id]; ok {
		st.CPUPercent = cpuPercent(prev.Sample, s)
	}
	if c.latest == nil {
		c.latest = map[uuid.UUID]Stats{}
	}
	c.latest[id] = st
	return st
}

func (c *statsCache) keepOnly(ids map[uuid.UUID]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range c.latest {
		if !ids[id] {
			delete(c.latest, id)
		}
	}
}

func cpuPercent(prev, cur Sample) float64 {
	wall := cur.At.Sub(prev.At)
	if wall <= 0 || cur.CPUNanos < prev.CPUNanos { // counters restart with the container
		return 0
	}
	return float64(cur.CPUNanos-prev.CPUNanos) / float64(wall.Nanoseconds()) * 100
}

// SampleAll refreshes the stats of every running container.
func (s *Service) SampleAll(ctx context.Context) error {
	runtimes, err := s.docker.List(ctx)
	if err != nil {
		return err
	}
	active, err := s.store.Active(ctx)
	if err != nil {
		return err
	}
	owners := make(map[uuid.UUID]uuid.UUID, len(active))
	for _, c := range active {
		owners[c.ID] = c.OwnerID
	}
	live := map[uuid.UUID]bool{}
	var g errgroup.Group
	g.SetLimit(s.cfg.StatsWorkers)
	for _, r := range runtimes {
		owner, known := owners[r.ContainerID]
		if !known || !r.Running {
			continue
		}
		live[r.ContainerID] = true
		g.Go(func() error {
			sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			// One container failing to answer must not hide the others.
			if smp, err := s.docker.Sample(sctx, r.DockerID); err == nil {
				s.stats.put(r.ContainerID, owner, smp)
			}
			return nil
		})
	}
	_ = g.Wait()
	s.stats.keepOnly(live)
	return nil
}

// LatestStats returns the cached sample of a container, if it has one.
func (s *Service) LatestStats(id uuid.UUID) (Stats, bool) { return s.stats.get(id) }

// AllStats returns the cached sample of every running container.
func (s *Service) AllStats() []Stats {
	s.stats.mu.RLock()
	defer s.stats.mu.RUnlock()
	out := make([]Stats, 0, len(s.stats.latest))
	for _, st := range s.stats.latest {
		out = append(out, st)
	}
	return out
}

// Stats returns a container's current resource use, sampling it now when the
// background loop has not reached it yet.
func (s *Service) Stats(ctx context.Context, caller identity.Caller, id uuid.UUID) (Stats, error) {
	c, err := s.Get(ctx, caller, id)
	if err != nil {
		return Stats{}, err
	}
	if c.State != domain.Running {
		return Stats{}, domain.ErrInvalidTransition.WithDetail("container is %s; only a running container has stats", c.State)
	}
	if st, ok := s.stats.get(id); ok && s.now().Sub(st.At) < 3*s.cfg.StatsInterval {
		return st, nil
	}
	smp, err := s.docker.Sample(ctx, c.Host())
	if errors.Is(err, ErrNoContainer) {
		return Stats{}, domain.ErrGone
	}
	if err != nil {
		return Stats{}, err
	}
	return s.stats.put(id, c.OwnerID, smp), nil
}
