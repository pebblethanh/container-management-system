package app

import (
	"context"
	"errors"
	"time"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// WatchDocker publishes Docker events to container.events (FR-CS-05). After a
// disconnect it resumes from the last event it recorded; repeats are dropped
// by a unique key.
func (s *Service) WatchDocker(ctx context.Context) error {
	since, err := s.store.LastDockerEvent(ctx)
	if err != nil {
		return err
	}
	if since.IsZero() {
		since = s.now()
	}
	for ctx.Err() == nil {
		err := s.docker.Events(ctx, since, func(ctx context.Context, e DockerEvent) error {
			if err := s.handleDockerEvent(ctx, e); err != nil {
				return err
			}
			since = e.At
			return nil
		})
		if ctx.Err() != nil {
			break
		}
		s.log.WarnContext(ctx, "Docker event stream interrupted; reconnecting", "error", err)
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return nil //nolint:nilerr // a stream error after cancellation is the normal way to stop
}

func (s *Service) handleDockerEvent(ctx context.Context, e DockerEvent) error {
	ctx = observability.WithContainerID(ctx, e.ContainerID.String())
	var rt *Runtime
	if e.Action == "start" {
		// Docker may have picked new host ports.
		switch r, err := s.docker.Inspect(ctx, domain.Container{ID: e.ContainerID}.Host()); {
		case err == nil && r.Running:
			rt = &r
		case err != nil && !errors.Is(err, ErrNoContainer):
			return err
		}
	}
	return s.store.InTx(ctx, func(tx Tx) error {
		// Lock waits for a user action in progress, so the state read here already
		// reflects a stop that caused this event.
		c, err := tx.Lock(ctx, e.ContainerID)
		if errors.Is(err, domain.ErrNotFound) {
			return nil // not in this catalog; the reconciler reports orphans
		}
		if err != nil {
			return err
		}
		var kind contracts.EventKind
		changed := false
		switch e.Action {
		case "start":
			kind = contracts.EventStarted
			if rt != nil {
				c.Spec.Ports, c.Health, changed = rt.Ports, rt.Health, true
			}
		case "die":
			kind = contracts.EventDied
			if c.State != domain.Running || s.intents.covers(c.ID, e.At) {
				kind = contracts.EventStopped
			}
			if kind == contracts.EventStopped && c.State == domain.Running {
				return nil // a restart in progress; the start event follows
			}
		case "oom":
			kind = contracts.EventOOM
		case "health_status":
			kind = contracts.EventHealthChanged
			c.Health, changed = e.Health, true
		default:
			return nil
		}
		if changed {
			if err := tx.Update(ctx, c); err != nil {
				return err
			}
		}
		ev := c.Event(kind, e.At)
		ev.ExitCode = e.ExitCode
		if kind == contracts.EventDied || kind == contracts.EventOOM {
			s.log.WarnContext(ctx, "container went down", "event", string(kind), "exit_code", e.ExitCode)
		}
		return tx.Publish(ctx, ev)
	})
}
