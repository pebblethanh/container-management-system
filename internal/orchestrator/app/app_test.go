package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/orchestrator/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

type fake struct {
	sagas   map[uuid.UUID]domain.Saga
	keys    map[string]Started
	seen    map[uuid.UUID]bool
	sent    []domain.Outgoing
	results []domain.Result
	busy    bool
	err     error
}

func (f *fake) Get(_ context.Context, id uuid.UUID) (domain.Saga, []domain.StepRecord, error) {
	s, ok := f.sagas[id]
	if !ok {
		return s, nil, domain.ErrNotFound
	}
	return s, []domain.StepRecord{{Step: 1}}, f.err
}

func (f *fake) Due(_ context.Context, now time.Time, _ int) ([]uuid.UUID, error) {
	var ids []uuid.UUID
	for id, s := range f.sagas {
		if !s.Status.Terminal() && !s.DeadlineAt.After(now) {
			ids = append(ids, id)
		}
	}
	return ids, f.err
}

func (f *fake) FindKey(_ context.Context, u uuid.UUID, k string, _ time.Time) (*Started, error) {
	if s, ok := f.keys[u.String()+k]; ok {
		return &s, nil
	}
	return nil, f.err
}
func (f *fake) PurgeKeys(context.Context, time.Time) error { clear(f.keys); return nil }

// InTx rolls the sagas back when fn fails.
func (f *fake) InTx(_ context.Context, fn func(Tx) error) error {
	if f.err != nil {
		return f.err
	}
	before := map[uuid.UUID]domain.Saga{}
	for k, v := range f.sagas {
		before[k] = v
	}
	err := fn(f)
	if err != nil {
		f.sagas = before
	}
	return err
}
func (f *fake) Insert(_ context.Context, s domain.Saga) error { f.sagas[s.ID] = s; return nil }
func (f *fake) Lock(_ context.Context, id uuid.UUID, skipBusy bool) (domain.Saga, error) {
	s, ok := f.sagas[id]
	if !ok || skipBusy && f.busy {
		return s, domain.ErrNotFound
	}
	return s, nil
}
func (f *fake) Update(_ context.Context, s domain.Saga) error { f.sagas[s.ID] = s; return nil }
func (f *fake) FinishStep(_ context.Context, _ uuid.UUID, r domain.Result) error {
	f.results = append(f.results, r)
	return nil
}

func (f *fake) Send(_ context.Context, _ uuid.UUID, o domain.Outgoing) error {
	f.sent = append(f.sent, o)
	return nil
}

func (f *fake) ClaimKey(_ context.Context, u uuid.UUID, i Idempotency, saga uuid.UUID, _ time.Time) (bool, error) {
	if _, taken := f.keys[u.String()+i.Key]; taken {
		return false, nil
	}
	f.keys[u.String()+i.Key] = Started{SagaID: saga, ContainerID: f.sagas[saga].ContainerID, Hash: i.Hash}
	return true, nil
}

func (f *fake) Begin(_ context.Context, e contracts.Envelope) (bool, error) {
	dup := f.seen[e.MessageID]
	f.seen[e.MessageID] = true
	return dup, nil
}

type counts map[string]int

func (c counts) Started(t domain.Type, o string)                   { c[string(t)+" "+o]++ }
func (c counts) Finished(t domain.Type, o string, _ time.Duration) { c[string(t)+" "+o]++ }

type fixture struct {
	*Service
	f     *fake
	n     counts
	clock time.Time
}

func setup() *fixture {
	x := &fixture{f: &fake{sagas: map[uuid.UUID]domain.Saga{}, keys: map[string]Started{}, seen: map[uuid.UUID]bool{}}, n: counts{}, clock: time.Now()}
	x.Service = New(x.f, domain.NewEngine(domain.Timeouts{Step: time.Second, Pull: time.Minute}), slog.New(slog.NewTextHandler(io.Discard, nil)), x.n)
	x.now = func() time.Time { return x.clock }
	return x
}

var caller = identity.Caller{UserID: uuid.New(), Role: identity.Developer}

func spec() contracts.ContainerSpec {
	return contracts.ContainerSpec{Name: "web", Image: "nginx", CPUMillis: 100, MemoryMiB: 64}
}

func (x *fixture) reply(t *testing.T, p contracts.Payload) contracts.Envelope {
	t.Helper()
	r, err := x.f.sent[len(x.f.sent)-1].Envelope.Reply(p, x.clock)
	require.NoError(t, err)
	require.NoError(t, x.HandleReply(t.Context(), r))
	return r
}

func TestCreate_FR_OR_01_FR_OR_05(t *testing.T) {
	x := setup()
	ctx := observability.WithRequestID(t.Context(), "req-1")
	st, err := x.StartCreate(ctx, caller, spec(), nil)
	require.NoError(t, err)
	require.Equal(t, "req-1", x.f.sagas[st.SagaID].RequestID)
	x.reply(t, contracts.QuotaReserved{})
	x.reply(t, contracts.ImagePulled{})
	x.reply(t, contracts.ContainerCreated{})
	last := x.reply(t, contracts.ContainerStarted{})
	require.NoError(t, x.HandleReply(ctx, last), "a duplicate is ignored")
	require.Len(t, x.f.sent, 4)
	require.Len(t, x.f.results, 4)
	require.Equal(t, 1, x.n["CreateContainer COMPLETED"])

	saga, steps, err := x.Get(ctx, caller, st.SagaID)
	require.NoError(t, err)
	require.Equal(t, domain.Completed, saga.Status)
	require.NotEmpty(t, steps)
	_, _, err = x.Get(ctx, identity.Caller{UserID: uuid.New(), Role: identity.Developer}, st.SagaID)
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, _, err = x.Get(ctx, identity.Caller{UserID: uuid.New(), Role: identity.Operator}, st.SagaID)
	require.NoError(t, err)
	_, _, err = x.Get(ctx, caller, uuid.New())
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestIdempotencyKey_FR_GW_06(t *testing.T) {
	x := setup()
	key := &Idempotency{Key: "k", Hash: []byte("a")}
	prior, err := x.FindReplay(t.Context(), caller, *key)
	require.NoError(t, err)
	require.Nil(t, prior)
	first, err := x.StartCreate(t.Context(), caller, spec(), key)
	require.NoError(t, err)
	again, err := x.StartCreate(t.Context(), caller, spec(), key)
	require.NoError(t, err)
	require.True(t, again.Replayed)
	require.Equal(t, first.SagaID, again.SagaID)
	require.Equal(t, first.ContainerID, again.ContainerID)
	require.Len(t, x.f.sagas, 1, "the losing saga is rolled back")
	require.Len(t, x.f.sent, 1)
	require.Equal(t, 1, x.n["CreateContainer duplicate"])
	_, err = x.StartDelete(t.Context(), caller, first.ContainerID, &Idempotency{Key: "k", Hash: []byte("b")})
	require.ErrorIs(t, err, domain.ErrKeyReused)
	require.NoError(t, x.PurgeKeys(t.Context()))
	_, err = x.StartDelete(t.Context(), caller, first.ContainerID, &Idempotency{Key: "k", Hash: []byte("b")})
	require.NoError(t, err)
}

func TestScan_FR_OR_02_FR_OR_03(t *testing.T) {
	x := setup()
	_, err := x.StartCreate(t.Context(), caller, spec(), nil)
	require.NoError(t, err)
	require.NoError(t, x.Scan(t.Context()))
	require.Len(t, x.f.sent, 1, "not due yet")
	x.clock = x.clock.Add(2 * time.Second)
	x.f.busy = true
	require.NoError(t, x.Scan(t.Context()))
	require.Len(t, x.f.sent, 1, "another instance is on it")
	x.f.busy = false
	require.NoError(t, x.Scan(t.Context()))
	require.Equal(t, "ReleaseQuota", x.f.sent[1].Envelope.Type)
	require.Equal(t, domain.StepTimedOut, x.f.results[0].Status)
	for range 2 * domain.MaxAttempts {
		x.clock = x.clock.Add(time.Hour)
		require.NoError(t, x.Scan(t.Context()))
	}
	require.Equal(t, 1, x.n["CreateContainer FAILED_NEEDS_ATTENTION"], "FR-OR-04")
}

func TestErrors(t *testing.T) {
	x := setup()
	_, err := x.StartCreate(t.Context(), caller, contracts.ContainerSpec{}, nil)
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)
	_, err = x.StartCreate(t.Context(), identity.Caller{}, spec(), nil)
	require.ErrorContains(t, err, "no caller")
	stray, err := contracts.NewEnvelope(contracts.QuotaReserved{}, x.clock)
	require.NoError(t, err)
	stray.SagaID = uuid.New()
	require.NoError(t, x.HandleReply(t.Context(), stray), "unknown sagas are logged, not retried")
	st, err := x.StartCreate(t.Context(), caller, spec(), nil)
	require.NoError(t, err)
	late, err := contracts.NewEnvelope(contracts.QuotaReserved{}, x.clock)
	require.NoError(t, err)
	late.SagaID, late.CausationID = st.SagaID, uuid.New()
	require.NoError(t, x.HandleReply(t.Context(), late))
	require.Equal(t, 1, x.f.sagas[st.SagaID].Step)
	wrong, err := x.f.sent[0].Envelope.Reply(contracts.ImagePulled{}, x.clock)
	require.NoError(t, err)
	require.ErrorContains(t, x.HandleReply(t.Context(), wrong), "unexpected reply")

	x.f.err = errors.New("db down")
	require.ErrorContains(t, x.Scan(t.Context()), "db down")
	_, err = x.StartCreate(t.Context(), caller, spec(), nil)
	require.ErrorContains(t, err, "db down")
}
