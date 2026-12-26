package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// HandleCommand runs one saga command (FR-CS-02). Docker work happens first and
// is idempotent, because containers are found by a name derived from their ID.
// Then one transaction claims the message, updates the catalog, and queues the
// event and the reply. A crash in between repeats the Docker work harmlessly.
//
// A returned error means "try again"; a command that cannot succeed gets a
// …Failed reply instead.
func (s *Service) HandleCommand(ctx context.Context, cmd contracts.Envelope) error {
	switch cmd.Type {
	case contracts.PullImage{}.MessageType():
		return dispatch(ctx, s, cmd, s.pullImage)
	case contracts.CreateContainer{}.MessageType():
		return dispatch(ctx, s, cmd, s.createContainer)
	case contracts.StartContainer{}.MessageType():
		return dispatch(ctx, s, cmd, s.startContainer)
	case contracts.StopContainer{}.MessageType():
		return dispatch(ctx, s, cmd, s.stopContainer)
	case contracts.RemoveContainer{}.MessageType():
		return dispatch(ctx, s, cmd, s.removeContainer)
	case contracts.MarkDeleting{}.MessageType():
		return dispatch(ctx, s, cmd, s.markDeleting)
	case contracts.RestoreState{}.MessageType():
		return dispatch(ctx, s, cmd, s.restoreState)
	}
	return fmt.Errorf("unknown command %q", cmd.Type)
}

// settle is the transactional half of a command: it returns the reply.
type settle func(tx Tx) (contracts.Payload, error)

func dispatch[T contracts.Payload](ctx context.Context, s *Service, cmd contracts.Envelope,
	work func(context.Context, contracts.Envelope, T) (uuid.UUID, settle, error),
) error {
	handled, err := s.store.Handled(ctx, cmd.MessageID)
	if err != nil {
		return err
	}
	var finish settle
	if !handled {
		p, err := contracts.Decode[T](cmd)
		if err != nil {
			return err
		}
		var id uuid.UUID
		if id, finish, err = work(ctx, cmd, p); err != nil {
			return err
		}
		ctx = observability.WithContainerID(ctx, id.String())
	}
	var reply contracts.Payload
	if err := s.store.InTx(ctx, func(tx Tx) error {
		if dup, err := tx.Begin(ctx, cmd); err != nil || dup {
			return err
		}
		if finish == nil {
			return errors.New("message was purged while being handled")
		}
		if reply, err = finish(tx); err != nil {
			return err
		}
		return tx.Reply(ctx, cmd, reply)
	}); err != nil {
		return fmt.Errorf("settle %s: %w", cmd.Type, err)
	}
	if f, ok := reply.(contracts.Failed); ok {
		s.log.WarnContext(ctx, "command failed", "command", cmd.Type, "code", f.Reason().Code, "reason", f.Reason().Message)
	} else if reply != nil {
		s.log.InfoContext(ctx, "command done", "command", cmd.Type, "reply", reply.MessageType())
	}
	return nil
}

func failure(err error) contracts.Failure {
	e := apperr.From(err)
	return contracts.Failure{Code: e.Reason, Message: e.Detail, Retryable: e.Kind == apperr.KindUnavailable || e.Kind == apperr.KindInternal}
}

func (s *Service) pullImage(ctx context.Context, cmd contracts.Envelope, p contracts.PullImage) (uuid.UUID, settle, error) {
	id := p.ContainerID
	spec, err := p.Spec.Normalize()
	if err == nil {
		// Committed on its own, so the container is visible while the image downloads.
		err = s.store.InTx(ctx, func(tx Tx) error {
			return tx.Insert(ctx, domain.New(id, p.OwnerID, cmd.SagaID, spec))
		})
	}
	var e *apperr.Error
	if errors.As(err, &e) { // bad spec or name taken: there is no catalog entry to update
		return id, func(Tx) (contracts.Payload, error) {
			return contracts.ImagePullFailed{Failure: failure(err)}, nil
		}, nil
	}
	if err != nil {
		return id, nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, s.cfg.PullTimeout)
	defer cancel()
	pullErr := s.docker.EnsureImage(pctx, spec.Image)
	if ctx.Err() != nil {
		return id, nil, ctx.Err() // shutting down: leave the message for the next start
	}
	return id, func(tx Tx) (contracts.Payload, error) {
		if pullErr != nil {
			return contracts.ImagePullFailed{Failure: failure(pullErr)}, s.fail(ctx, tx, id)
		}
		return contracts.ImagePulled{}, nil
	}, nil
}

// fail marks a container FAILED unless it already reached a final state.
func (s *Service) fail(ctx context.Context, tx Tx, id uuid.UUID) error {
	c, err := tx.Lock(ctx, id)
	if err != nil {
		return err
	}
	if !c.State.CanBecome(domain.Failed) {
		return nil
	}
	c.State = domain.Failed
	return tx.Update(ctx, c)
}

func (s *Service) createContainer(ctx context.Context, _ contracts.Envelope, p contracts.CreateContainer) (uuid.UUID, settle, error) {
	id := p.ContainerID
	var c domain.Container
	err := s.store.InTx(ctx, func(tx Tx) error {
		var err error
		if c, err = tx.Lock(ctx, id); err != nil || c.State == domain.Creating {
			return err
		}
		if err := c.To(domain.Creating); err != nil {
			return err
		}
		return tx.Update(ctx, c)
	})
	var dockerID string
	if err == nil {
		dockerID, err = s.docker.Create(ctx, c)
	}
	if err != nil && !isTyped(err) {
		return id, nil, err
	}
	return id, func(tx Tx) (contracts.Payload, error) {
		if err != nil {
			reply := contracts.ContainerCreateFailed{Failure: failure(err)}
			if errors.Is(err, domain.ErrNotFound) || errors.Is(err, domain.ErrInvalidTransition) {
				return reply, nil
			}
			return reply, s.fail(ctx, tx, id)
		}
		c, err := tx.Lock(ctx, id)
		if err != nil {
			return nil, err
		}
		c.DockerID = dockerID
		if err := tx.Update(ctx, c); err != nil {
			return nil, err
		}
		return contracts.ContainerCreated{DockerID: dockerID}, tx.Publish(ctx, c.Event(contracts.EventCreated, s.now()))
	}, nil
}

func isTyped(err error) bool {
	var e *apperr.Error
	return errors.As(err, &e)
}

func (s *Service) startContainer(ctx context.Context, _ contracts.Envelope, p contracts.StartContainer) (uuid.UUID, settle, error) {
	id := p.ContainerID
	c, err := s.store.Get(ctx, id)
	if err == nil && c.State != domain.Creating && c.State != domain.Running {
		err = domain.ErrInvalidTransition.WithDetail("container is %s", c.State)
	}
	var rt Runtime
	if err == nil {
		err = s.docker.Start(ctx, c.Host())
	}
	if err == nil {
		rt, err = s.docker.Inspect(ctx, c.Host())
	}
	if err == nil && !rt.Running {
		err = ErrExited.WithDetail("the container exited with code %d as soon as it started", rt.ExitCode)
	}
	if err != nil && !isTyped(err) {
		return id, nil, err
	}
	return id, func(tx Tx) (contracts.Payload, error) {
		if err != nil {
			reply := contracts.ContainerStartFailed{Failure: failure(err)}
			if errors.Is(err, domain.ErrNotFound) {
				return reply, nil
			}
			return reply, s.fail(ctx, tx, id)
		}
		c, err := tx.Lock(ctx, id)
		if err != nil {
			return nil, err
		}
		if c.State != domain.Running {
			if err := c.To(domain.Running); err != nil {
				return contracts.ContainerStartFailed{Failure: failure(err)}, nil
			}
		}
		c.Spec.Ports, c.Health = rt.Ports, rt.Health
		return contracts.ContainerStarted{}, tx.Update(ctx, c)
	}, nil
}

func (s *Service) stopContainer(ctx context.Context, _ contracts.Envelope, p contracts.StopContainer) (uuid.UUID, settle, error) {
	id := p.ContainerID
	done := s.intents.begin(id, s.now())
	err := s.docker.Stop(ctx, domain.Container{ID: id}.Host(), time.Duration(p.TimeoutSeconds)*time.Second)
	done(s.now())
	return id, func(tx Tx) (contracts.Payload, error) {
		if err != nil && !errors.Is(err, ErrNoContainer) {
			return contracts.ContainerStopFailed{Failure: failure(err)}, nil
		}
		c, err := tx.Lock(ctx, id)
		if errors.Is(err, domain.ErrNotFound) {
			return contracts.ContainerStopped{}, nil
		}
		if err != nil {
			return nil, err
		}
		if c.State == domain.Running {
			if err := c.To(domain.Stopped); err != nil {
				return nil, err
			}
			if err := tx.Update(ctx, c); err != nil {
				return nil, err
			}
		}
		return contracts.ContainerStopped{}, nil
	}, nil
}

func (s *Service) removeContainer(ctx context.Context, _ contracts.Envelope, p contracts.RemoveContainer) (uuid.UUID, settle, error) {
	id, host := p.ContainerID, domain.Container{ID: p.ContainerID}.Host()
	final := domain.State(p.FinalState)
	if final != domain.Deleted && final != domain.Failed {
		return id, nil, fmt.Errorf("remove container: bad final state %q", p.FinalState)
	}
	done := s.intents.begin(id, s.now())
	var err error
	if !p.Force {
		if err = s.docker.Stop(ctx, host, s.cfg.StopTimeout); errors.Is(err, ErrNoContainer) {
			err = nil
		}
	}
	if err == nil {
		err = s.docker.Remove(ctx, host)
	}
	done(s.now())
	s.stats.forget(id)
	return id, func(tx Tx) (contracts.Payload, error) {
		if err != nil {
			f := failure(err)
			f.Retryable = true                                      // the container is still there, so removing it stays worthwhile
			return contracts.ContainerRemoveFailed{Failure: f}, nil //nolint:nilerr // the reply carries the error
		}
		c, err := tx.Lock(ctx, id)
		if errors.Is(err, domain.ErrNotFound) {
			return contracts.ContainerRemoved{}, nil // the create never got as far as the catalog
		}
		if err != nil {
			return nil, err
		}
		if c.State != final {
			if err := c.To(final); err != nil {
				return contracts.ContainerRemoveFailed{Failure: failure(err)}, nil
			}
		}
		c.Health = domain.HealthNone
		if err := tx.Update(ctx, c); err != nil {
			return nil, err
		}
		return contracts.ContainerRemoved{}, tx.Publish(ctx, c.Event(contracts.EventRemoved, s.now()))
	}, nil
}

func (s *Service) markDeleting(ctx context.Context, cmd contracts.Envelope, p contracts.MarkDeleting) (uuid.UUID, settle, error) {
	return p.ContainerID, func(tx Tx) (contracts.Payload, error) {
		c, err := tx.Lock(ctx, p.ContainerID)
		if err == nil {
			err = c.MarkDeleting(cmd.SagaID)
		}
		if isTyped(err) {
			return contracts.MarkDeletingFailed{Failure: failure(err)}, nil
		}
		if err != nil {
			return nil, err
		}
		return contracts.Marked{OwnerID: c.OwnerID, ReservationSagaID: c.CreatedSagaID}, tx.Update(ctx, c)
	}, nil
}

func (s *Service) restoreState(ctx context.Context, cmd contracts.Envelope, p contracts.RestoreState) (uuid.UUID, settle, error) {
	return p.ContainerID, func(tx Tx) (contracts.Payload, error) {
		c, err := tx.Lock(ctx, p.ContainerID)
		if errors.Is(err, domain.ErrNotFound) {
			return contracts.StateRestored{}, nil
		}
		if err != nil {
			return nil, err
		}
		if err := c.RestoreState(cmd.SagaID); err != nil {
			return contracts.RestoreStateFailed{Failure: failure(err)}, nil
		}
		return contracts.StateRestored{}, tx.Update(ctx, c)
	}, nil
}
