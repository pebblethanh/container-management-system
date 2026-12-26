// Package app runs sagas: it starts them, feeds replies and deadlines to the
// engine, and stores each decision together with the command it produced.
package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/orchestrator/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// KeyLifetime is how long an Idempotency-Key is remembered (FR-GW-06).
const KeyLifetime = 24 * time.Hour

const scanBatch = 100

// Idempotency identifies a client request across retries.
type Idempotency struct {
	Key  string
	Hash []byte
}

// Started identifies the saga that serves a request.
type Started struct {
	SagaID      uuid.UUID
	ContainerID uuid.UUID
	Hash        []byte // of the request that started it
	Replayed    bool
}

// Store keeps sagas.
type Store interface {
	Get(ctx context.Context, id uuid.UUID) (domain.Saga, []domain.StepRecord, error)
	// Due returns sagas whose deadline has passed, oldest first. The time a
	// command spends in the outbox does not count.
	Due(ctx context.Context, now time.Time, limit int) ([]uuid.UUID, error)
	// FindKey returns the saga started with key since notBefore, if any.
	FindKey(ctx context.Context, user uuid.UUID, key string, notBefore time.Time) (*Started, error)
	PurgeKeys(ctx context.Context, before time.Time) error
	InTx(ctx context.Context, fn func(Tx) error) error
}

// Tx is a transaction on the store.
type Tx interface {
	Insert(ctx context.Context, s domain.Saga) error
	// Lock returns the saga for update, or ErrNotFound. With skipBusy it also
	// returns ErrNotFound when another instance holds the lock.
	Lock(ctx context.Context, id uuid.UUID, skipBusy bool) (domain.Saga, error)
	Update(ctx context.Context, s domain.Saga) error
	FinishStep(ctx context.Context, saga uuid.UUID, r domain.Result) error
	// Send appends the command to the saga's history and to the outbox.
	Send(ctx context.Context, saga uuid.UUID, o domain.Outgoing) error
	// ClaimKey ties key to saga and returns false when a request made since
	// notBefore already has it.
	ClaimKey(ctx context.Context, user uuid.UUID, i Idempotency, saga uuid.UUID, notBefore time.Time) (bool, error)
	// Begin reports whether the message was handled before.
	Begin(ctx context.Context, e contracts.Envelope) (duplicate bool, err error)
}

// Metrics counts sagas.
type Metrics interface {
	Started(t domain.Type, outcome string)
	Finished(t domain.Type, outcome string, took time.Duration)
}

// Service implements the use cases.
type Service struct {
	store   Store
	engine  domain.Engine
	log     *slog.Logger
	metrics Metrics
	now     func() time.Time
}

// New returns a Service.
func New(store Store, engine domain.Engine, log *slog.Logger, m Metrics) *Service {
	return &Service{store, engine, log, m, time.Now}
}

// StartCreate starts a CreateContainer saga for the caller. The container's ID
// is chosen here so that the client learns it at once.
func (s *Service) StartCreate(ctx context.Context, caller identity.Caller, spec contracts.ContainerSpec, idem *Idempotency) (Started, error) {
	spec, err := spec.Normalize()
	if err != nil {
		return Started{}, err
	}
	container, err := uuid.NewV7()
	if err != nil {
		return Started{}, fmt.Errorf("new container id: %w", err)
	}
	return s.start(ctx, domain.CreateContainer, caller, container, domain.Data{Spec: spec}, idem)
}

// StartDelete starts a DeleteContainer saga. The gateway has already checked
// that the caller may access the container.
func (s *Service) StartDelete(ctx context.Context, caller identity.Caller, container uuid.UUID, idem *Idempotency) (Started, error) {
	return s.start(ctx, domain.DeleteContainer, caller, container, domain.Data{}, idem)
}

var errKeyTaken = errors.New("idempotency key taken")

func (s *Service) start(ctx context.Context, typ domain.Type, caller identity.Caller, container uuid.UUID, data domain.Data, idem *Idempotency) (Started, error) {
	if caller.UserID == uuid.Nil {
		return Started{}, errors.New("start saga: no caller identity")
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Started{}, fmt.Errorf("new saga id: %w", err)
	}
	now := s.now()
	saga := domain.New(typ, id, caller.UserID, container, data, observability.RequestID(ctx))
	ctx = observability.WithContainerID(observability.WithSagaID(ctx, id.String()), container.String())
	err = s.store.InTx(ctx, func(tx Tx) error {
		t, err := s.engine.Start(&saga, now)
		if err != nil {
			return err
		}
		if err := tx.Insert(ctx, saga); err != nil {
			return err
		}
		if idem != nil {
			// Losing a race for the key undoes the insert above.
			if ok, err := tx.ClaimKey(ctx, caller.UserID, *idem, id, now.Add(-KeyLifetime)); err != nil {
				return err
			} else if !ok {
				return errKeyTaken
			}
		}
		return tx.Send(ctx, id, *t.Send)
	})
	if errors.Is(err, errKeyTaken) {
		prior, err := s.FindReplay(ctx, caller, *idem)
		if err != nil {
			return Started{}, err
		}
		if prior == nil {
			return Started{}, errors.New("the idempotency key expired during the request")
		}
		s.metrics.Started(typ, "duplicate")
		return *prior, nil
	}
	if err != nil {
		return Started{}, fmt.Errorf("start %s: %w", typ, err)
	}
	s.metrics.Started(typ, "accepted")
	s.log.InfoContext(ctx, "saga started", "type", string(typ))
	return Started{SagaID: id, ContainerID: container}, nil
}

// FindReplay returns the saga that a request with this key already started, or
// nil. It fails when the key was used for a different request.
func (s *Service) FindReplay(ctx context.Context, caller identity.Caller, idem Idempotency) (*Started, error) {
	prior, err := s.store.FindKey(ctx, caller.UserID, idem.Key, s.now().Add(-KeyLifetime))
	if err != nil || prior == nil {
		return nil, err
	}
	if !bytes.Equal(prior.Hash, idem.Hash) {
		return nil, domain.ErrKeyReused
	}
	prior.Replayed = true
	return prior, nil
}

// Get returns a saga and its history to its owner or an operator (FR-OR-05).
func (s *Service) Get(ctx context.Context, caller identity.Caller, id uuid.UUID) (domain.Saga, []domain.StepRecord, error) {
	saga, steps, err := s.store.Get(ctx, id)
	if err == nil && !caller.CanAccess(saga.UserID) {
		return domain.Saga{}, nil, domain.ErrNotFound
	}
	return saga, steps, err
}

// HandleReply applies a participant's reply.
func (s *Service) HandleReply(ctx context.Context, r contracts.Envelope) error {
	var after domain.Saga
	applied := false
	err := s.store.InTx(ctx, func(tx Tx) error {
		if dup, err := tx.Begin(ctx, r); err != nil || dup {
			return err
		}
		saga, err := tx.Lock(ctx, r.SagaID, false)
		if errors.Is(err, domain.ErrNotFound) {
			s.log.WarnContext(ctx, "reply for an unknown saga", "reply", r.Type)
			return nil
		}
		if err != nil {
			return err
		}
		t, ok, err := s.engine.OnReply(&saga, r, s.now())
		if err != nil {
			return err
		}
		if !ok {
			s.log.InfoContext(ctx, "ignored a late reply", "reply", r.Type, "step", r.Step)
			return nil
		}
		after, applied = saga, true
		return save(ctx, tx, saga, t)
	})
	if err != nil {
		return fmt.Errorf("handle %s: %w", r.Type, err)
	}
	if applied {
		s.report(ctx, after, r.Type)
	}
	return nil
}

func save(ctx context.Context, tx Tx, saga domain.Saga, t domain.Transition) error {
	if t.Result != nil {
		if err := tx.FinishStep(ctx, saga.ID, *t.Result); err != nil {
			return err
		}
	}
	if err := tx.Update(ctx, saga); err != nil {
		return err
	}
	if t.Send == nil {
		return nil
	}
	return tx.Send(ctx, saga.ID, *t.Send)
}

func (s *Service) report(ctx context.Context, saga domain.Saga, cause string) {
	level := slog.LevelInfo
	switch {
	case saga.Status == domain.NeedsAttention:
		level = slog.LevelError
	case saga.Status == domain.Compensated || saga.Attempt > 1:
		level = slog.LevelWarn
	}
	s.log.Log(ctx, level, "saga advanced", "type", string(saga.Type), "saga_status", string(saga.Status),
		"step", saga.Step, "attempt", saga.Attempt, "cause", cause, "error", saga.Error)
	if saga.Status.Terminal() {
		s.metrics.Finished(saga.Type, string(saga.Status), saga.UpdatedAt.Sub(saga.CreatedAt))
	}
}

// Scan acts on every saga whose deadline has passed. Because deadlines live in
// the database, it is also what resumes sagas after a restart (FR-OR-02).
func (s *Service) Scan(ctx context.Context) error {
	for {
		ids, err := s.store.Due(ctx, s.now(), scanBatch)
		if err != nil {
			return err
		}
		var failed []error
		for _, id := range ids {
			if err := s.expire(ctx, id); err != nil {
				failed = append(failed, fmt.Errorf("saga %s: %w", id, err))
			}
		}
		if len(ids) < scanBatch || len(failed) > 0 {
			return errors.Join(failed...)
		}
	}
}

func (s *Service) expire(ctx context.Context, id uuid.UUID) error {
	var after domain.Saga
	applied := false
	err := s.store.InTx(ctx, func(tx Tx) error {
		saga, err := tx.Lock(ctx, id, true)
		if errors.Is(err, domain.ErrNotFound) {
			return nil // a reply or another instance is dealing with it
		}
		if err != nil {
			return err
		}
		ctx = observability.WithSagaID(observability.WithRequestID(ctx, saga.RequestID), id.String())
		ctx = observability.WithContainerID(ctx, saga.ContainerID.String())
		t, ok, err := s.engine.OnDeadline(&saga, s.now())
		if err != nil || !ok {
			return err
		}
		after, applied = saga, true
		return save(ctx, tx, saga, t)
	})
	if err == nil && applied {
		s.report(ctx, after, "deadline")
	}
	return err
}

// PurgeKeys forgets expired idempotency keys.
func (s *Service) PurgeKeys(ctx context.Context) error {
	return s.store.PurgeKeys(ctx, s.now().Add(-KeyLifetime))
}
