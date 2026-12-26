// Package pg stores sagas in Postgres.
package pg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/frozenlake208/container-management-system/internal/orchestrator/adapters/pg/sqlcgen"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/app"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/idempotency"
	"github.com/frozenlake208/container-management-system/pkg/observability"
	"github.com/frozenlake208/container-management-system/pkg/outbox"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

// Store implements app.Store.
type Store struct {
	db *pgxpool.Pool
	q  *sqlcgen.Queries
}

// New returns a Store on db.
func New(db *pgxpool.Pool) *Store { return &Store{db, sqlcgen.New(db)} }

func ptr[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func val[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}

func toSaga(r sqlcgen.Saga, err error) (domain.Saga, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Saga{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Saga{}, fmt.Errorf("load saga: %w", err)
	}
	s := domain.Saga{
		ID: r.ID, Type: domain.Type(r.Type), Status: domain.Status(r.Status), Step: int(r.CurrentStep), Attempt: int(r.Attempt),
		UserID: r.UserID, ContainerID: val(r.ContainerID), OutstandingID: val(r.OutstandingID), DeadlineAt: val(r.DeadlineAt),
		Error: val(r.Error), RequestID: r.RequestID, CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
	}
	if err := json.Unmarshal(r.Payload, &s.Data); err != nil {
		return s, fmt.Errorf("decode saga data: %w", err)
	}
	return s, nil
}

// Get implements app.Store.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (domain.Saga, []domain.StepRecord, error) {
	saga, err := toSaga(s.q.GetSaga(ctx, id))
	if err != nil {
		return saga, nil, err
	}
	rows, err := s.q.ListSteps(ctx, id)
	if err != nil {
		return saga, nil, fmt.Errorf("load saga steps: %w", err)
	}
	steps := make([]domain.StepRecord, len(rows))
	for i, r := range rows {
		steps[i] = domain.StepRecord{
			Step: int(r.Step), Name: r.Name, Direction: contracts.Direction(r.Direction), Status: domain.StepStatus(r.Status),
			Error: r.Error, Attempt: int(r.Attempt), StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
		}
	}
	return saga, steps, nil
}

// Due implements app.Store.
func (s *Store) Due(ctx context.Context, now time.Time, limit int) ([]uuid.UUID, error) {
	ids, err := s.q.DueSagas(ctx, sqlcgen.DueSagasParams{Now: now, MaxRows: int32(limit)}) //nolint:gosec // a small constant
	if err != nil {
		return nil, fmt.Errorf("find due sagas: %w", err)
	}
	return ids, nil
}

// FindKey implements app.Store.
func (s *Store) FindKey(ctx context.Context, user uuid.UUID, key string, notBefore time.Time) (*app.Started, error) {
	r, err := s.q.FindKey(ctx, sqlcgen.FindKeyParams{UserID: user, Key: key, NotBefore: notBefore})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil //nolint:nilnil // documented: nil means the key is new
	}
	if err != nil {
		return nil, fmt.Errorf("look up idempotency key: %w", err)
	}
	return &app.Started{SagaID: r.SagaID, ContainerID: val(r.ContainerID), Hash: r.RequestHash}, nil
}

// PurgeKeys implements app.Store.
func (s *Store) PurgeKeys(ctx context.Context, before time.Time) error {
	if err := s.q.PurgeKeys(ctx, before); err != nil {
		return fmt.Errorf("purge idempotency keys: %w", err)
	}
	return nil
}

func (s *Store) count(ctx context.Context) (inFlight, attention []observability.Sample, err error) {
	rows, err := s.q.CountByStatus(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("count sagas: %w", err)
	}
	running, stuck := map[domain.Type]float64{}, map[domain.Type]float64{}
	for _, r := range rows {
		if domain.Status(r.Status) == domain.NeedsAttention {
			stuck[domain.Type(r.Type)] += float64(r.N)
		} else {
			running[domain.Type(r.Type)] += float64(r.N)
		}
	}
	for _, t := range domain.Types { // zeroes included, so alerts see a series
		inFlight = append(inFlight, observability.Sample{Value: running[t], Labels: []string{string(t)}})
		attention = append(attention, observability.Sample{Value: stuck[t], Labels: []string{string(t)}})
	}
	return inFlight, attention, nil
}

// InFlight counts unfinished sagas by type.
func (s *Store) InFlight(ctx context.Context) ([]observability.Sample, error) {
	n, _, err := s.count(ctx)
	return n, err
}

// NeedAttention counts sagas that gave up, by type.
func (s *Store) NeedAttention(ctx context.Context) ([]observability.Sample, error) {
	_, n, err := s.count(ctx)
	return n, err
}

// InTx implements app.Store.
func (s *Store) InTx(ctx context.Context, fn func(app.Tx) error) error {
	return pgutil.InTx(ctx, s.db, func(t pgx.Tx) error { return fn(&tx{t, s.q.WithTx(t)}) })
}

type tx struct {
	tx pgx.Tx
	q  *sqlcgen.Queries
}

func (t *tx) Insert(ctx context.Context, s domain.Saga) error {
	data, err := json.Marshal(s.Data)
	if err != nil {
		return fmt.Errorf("encode saga data: %w", err)
	}
	if err := t.q.InsertSaga(ctx, sqlcgen.InsertSagaParams{
		ID: s.ID, Type: string(s.Type), Status: string(s.Status), CurrentStep: int32(s.Step), Attempt: int32(s.Attempt), //nolint:gosec // small counters
		OutstandingID: ptr(s.OutstandingID), Payload: data, Error: ptr(s.Error), ContainerID: ptr(s.ContainerID), UserID: s.UserID,
		RequestID: s.RequestID, DeadlineAt: ptr(s.DeadlineAt), CreatedAt: s.CreatedAt, UpdatedAt: s.UpdatedAt,
	}); err != nil {
		return fmt.Errorf("insert saga: %w", err)
	}
	return nil
}

func (t *tx) Lock(ctx context.Context, id uuid.UUID, skipBusy bool) (domain.Saga, error) {
	if skipBusy {
		return toSaga(t.q.LockSagaIfFree(ctx, id))
	}
	return toSaga(t.q.LockSaga(ctx, id))
}

func (t *tx) Update(ctx context.Context, s domain.Saga) error {
	data, err := json.Marshal(s.Data)
	if err != nil {
		return fmt.Errorf("encode saga data: %w", err)
	}
	if err := t.q.UpdateSaga(ctx, sqlcgen.UpdateSagaParams{
		ID: s.ID, Status: string(s.Status), CurrentStep: int32(s.Step), Attempt: int32(s.Attempt), //nolint:gosec // small counters
		OutstandingID: ptr(s.OutstandingID), Payload: data, Error: ptr(s.Error), DeadlineAt: ptr(s.DeadlineAt), UpdatedAt: s.UpdatedAt,
	}); err != nil {
		return fmt.Errorf("update saga: %w", err)
	}
	return nil
}

func (t *tx) FinishStep(ctx context.Context, saga uuid.UUID, r domain.Result) error {
	var reply []byte
	if r.Reply != nil {
		var err error
		if reply, err = json.Marshal(r.Reply); err != nil {
			return fmt.Errorf("encode reply: %w", err)
		}
	}
	if err := t.q.FinishStep(ctx, sqlcgen.FinishStepParams{SagaID: saga, Status: string(r.Status), Reply: reply, Error: ptr(r.Error)}); err != nil {
		return fmt.Errorf("finish saga step: %w", err)
	}
	return nil
}

func (t *tx) Send(ctx context.Context, saga uuid.UUID, o domain.Outgoing) error {
	logged, err := redact(o.Envelope)
	if err != nil {
		return err
	}
	if err := t.q.InsertStep(ctx, sqlcgen.InsertStepParams{
		SagaID: saga, Step: int32(o.Envelope.Step), Name: o.Envelope.Type, Direction: string(o.Envelope.Direction), //nolint:gosec // small counters
		Command: logged, Attempt: int32(o.Attempt), StartedAt: o.Envelope.OccurredAt, //nolint:gosec // small counters
	}); err != nil {
		return fmt.Errorf("insert saga step: %w", err)
	}
	replyTo := contracts.TopicContainerReplies
	if o.Topic == contracts.TopicQuotaCommands {
		replyTo = contracts.TopicQuotaReplies
	}
	return outbox.Add(ctx, t.tx, o.Topic, o.Key, o.Envelope, replyTo)
}

// redact returns the command as kept in the history: without env values, which
// may be secrets.
func redact(e contracts.Envelope) ([]byte, error) {
	if e.Type == (contracts.PullImage{}).MessageType() {
		p, err := contracts.Decode[contracts.PullImage](e)
		if err != nil {
			return nil, err
		}
		for k := range p.Spec.Env {
			p.Spec.Env[k] = "[REDACTED]"
		}
		if e.Payload, err = json.Marshal(p); err != nil {
			return nil, fmt.Errorf("encode command: %w", err)
		}
	}
	b, err := json.Marshal(e)
	if err != nil {
		return nil, fmt.Errorf("encode command: %w", err)
	}
	return b, nil
}

func (t *tx) ClaimKey(ctx context.Context, user uuid.UUID, i app.Idempotency, saga uuid.UUID, notBefore time.Time) (bool, error) {
	n, err := t.q.ClaimKey(ctx, sqlcgen.ClaimKeyParams{UserID: user, Key: i.Key, RequestHash: i.Hash, SagaID: saga, NotBefore: notBefore})
	if err != nil {
		return false, fmt.Errorf("claim idempotency key: %w", err)
	}
	return n == 1, nil
}

func (t *tx) Begin(ctx context.Context, e contracts.Envelope) (bool, error) {
	return idempotency.Begin(ctx, t.tx, e)
}
