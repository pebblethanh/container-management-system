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

	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

type reservation struct {
	user     uuid.UUID
	cpu, mem int
	status   ReservationStatus
}

type fake struct {
	users   map[uuid.UUID]domain.User
	keys    map[string]domain.APIKey
	quotas  map[uuid.UUID]domain.Quota
	res     map[uuid.UUID]reservation
	replies map[uuid.UUID]contracts.Payload
	sent    []contracts.Payload
	err     error
}

func (f *fake) Authenticate(_ context.Context, h []byte) (Principal, error) {
	k, ok := f.keys[string(h)]
	if !ok {
		return Principal{}, domain.ErrBadKey
	}
	return Principal{k.ID, f.users[k.UserID]}, nil
}

func (f *fake) QuotaAndUsage(ctx context.Context, u uuid.UUID) (domain.Quota, domain.Usage, error) {
	q, err := f.LockQuota(ctx, u)
	use, _ := f.Usage(ctx, u)
	return q, use, err
}

func (f *fake) SetQuota(_ context.Context, u uuid.UUID, q domain.Quota) error {
	if _, ok := f.quotas[u]; !ok {
		return domain.ErrUserNotFound
	}
	f.quotas[u] = q
	return nil
}
func (f *fake) AddKey(_ context.Context, k domain.APIKey) error {
	f.keys[string(k.Hash)] = k
	return f.err
}
func (f *fake) RevokeKey(_ context.Context, _, key uuid.UUID) error {
	for h, k := range f.keys {
		if k.ID == key {
			delete(f.keys, h)
			return nil
		}
	}
	return domain.ErrKeyNotFound
}

func (f *fake) HasOperator(context.Context) (bool, error) {
	for _, u := range f.users {
		if u.Role == identity.Operator {
			return true, f.err
		}
	}
	return false, f.err
}
func (f *fake) InTx(_ context.Context, fn func(Tx) error) error { return errors.Join(f.err, fn(f)) }
func (f *fake) CreateUser(_ context.Context, u domain.User, k domain.APIKey, q domain.Quota) (domain.User, error) {
	f.users[u.ID], f.keys[string(k.Hash)], f.quotas[u.ID] = u, k, q
	return u, nil
}

func (f *fake) LockQuota(_ context.Context, u uuid.UUID) (domain.Quota, error) {
	q, ok := f.quotas[u]
	if !ok {
		return q, domain.ErrUserNotFound
	}
	return q, nil
}

func (f *fake) Usage(_ context.Context, u uuid.UUID) (domain.Usage, error) {
	var out domain.Usage
	for _, r := range f.res {
		if r.user == u && r.status == Held {
			out.Containers++
			out.CPUMillis += r.cpu
			out.MemoryMiB += r.mem
		}
	}
	return out, nil
}

func (f *fake) Reservation(_ context.Context, s uuid.UUID) (ReservationStatus, error) {
	return f.res[s].status, nil
}

func (f *fake) Reserve(_ context.Context, s, u uuid.UUID, cpu, mem int) error {
	f.res[s] = reservation{u, cpu, mem, Held}
	return nil
}

func (f *fake) Release(_ context.Context, s, u uuid.UUID) error {
	r := f.res[s]
	r.user, r.status = u, Released
	f.res[s] = r
	return nil
}

func (f *fake) Begin(_ context.Context, c contracts.Envelope) (bool, error) {
	r, dup := f.replies[c.MessageID]
	if dup {
		f.sent = append(f.sent, r)
	}
	return dup, nil
}

func (f *fake) Reply(_ context.Context, c contracts.Envelope, p contracts.Payload) error {
	f.replies[c.MessageID] = p
	f.sent = append(f.sent, p)
	return nil
}

var operator = identity.Caller{UserID: uuid.New(), Role: identity.Operator}

func setup() (*Service, *fake) {
	f := &fake{
		users: map[uuid.UUID]domain.User{}, keys: map[string]domain.APIKey{}, quotas: map[uuid.UUID]domain.Quota{},
		res: map[uuid.UUID]reservation{}, replies: map[uuid.UUID]contracts.Payload{},
	}
	return New(f, slog.New(slog.NewTextHandler(io.Discard, nil)), domain.Quota{MaxContainers: 2, MaxCPUMillis: 1000, MaxMemoryMiB: 512}), f
}

func TestUsersAndKeys_FR_US_01(t *testing.T) {
	s, _ := setup()
	ctx := t.Context()
	a, err := s.CreateUser(ctx, operator, "dev@example.com", "", nil)
	require.NoError(t, err)
	require.Equal(t, 2, a.Quota.MaxContainers, "default quota")
	p, err := s.Authenticate(ctx, domain.HashKey(a.Plaintext))
	require.NoError(t, err)
	require.Equal(t, a.User.ID, p.User.ID)

	k, second, err := s.CreateAPIKey(ctx, operator, a.User.ID)
	require.NoError(t, err)
	require.NotEqual(t, a.Plaintext, second)
	require.NoError(t, s.RevokeAPIKey(ctx, operator, a.User.ID, k.ID))
	_, err = s.Authenticate(ctx, domain.HashKey(second))
	require.ErrorIs(t, err, domain.ErrBadKey)

	custom, err := s.CreateUser(ctx, operator, "big@example.com", identity.Operator, &domain.Quota{MaxContainers: 50})
	require.NoError(t, err)
	require.Equal(t, 50, custom.Quota.MaxContainers)
	_, err = s.CreateUser(ctx, operator, "bad", "", nil)
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)
	_, err = s.CreateUser(ctx, operator, "a@b.c", "", &domain.Quota{MaxContainers: -1})
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)
}

func TestOnlyOperatorsAdminister_FR_US_05(t *testing.T) {
	s, _ := setup()
	ctx := t.Context()
	a, err := s.CreateUser(ctx, operator, "dev@example.com", "", nil)
	require.NoError(t, err)
	dev := identity.Caller{UserID: a.User.ID, Role: identity.Developer}
	_, err = s.CreateUser(ctx, dev, "x@y.z", "", nil)
	require.ErrorIs(t, err, domain.ErrForbidden)
	_, _, err = s.CreateAPIKey(ctx, dev, a.User.ID)
	require.ErrorIs(t, err, domain.ErrForbidden)
	require.ErrorIs(t, s.RevokeAPIKey(ctx, dev, a.User.ID, uuid.New()), domain.ErrForbidden)
	_, _, err = s.SetQuota(ctx, dev, a.User.ID, domain.Quota{})
	require.ErrorIs(t, err, domain.ErrForbidden)
	_, _, err = s.Quota(ctx, dev, uuid.New())
	require.ErrorIs(t, err, domain.ErrForbidden)
	q, _, err := s.Quota(ctx, dev, a.User.ID)
	require.NoError(t, err)
	require.Equal(t, 2, q.MaxContainers)

	q, _, err = s.SetQuota(ctx, operator, a.User.ID, domain.Quota{MaxContainers: 7})
	require.NoError(t, err)
	require.Equal(t, 7, q.MaxContainers)
	_, _, err = s.SetQuota(ctx, operator, uuid.New(), domain.Quota{})
	require.ErrorIs(t, err, domain.ErrUserNotFound)
	_, _, err = s.SetQuota(ctx, operator, a.User.ID, domain.Quota{MaxCPUMillis: -1})
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)
}

func TestBootstrap(t *testing.T) {
	s, f := setup()
	require.NoError(t, s.Bootstrap(t.Context(), "", ""))
	require.Empty(t, f.users)
	key := domain.GenerateKey()
	for range 2 {
		require.NoError(t, s.Bootstrap(t.Context(), "op@example.com", key))
	}
	require.Len(t, f.users, 1)
	p, err := s.Authenticate(t.Context(), domain.HashKey(key))
	require.NoError(t, err)
	require.Equal(t, identity.Operator, p.User.Role)
	s, _ = setup()
	require.ErrorContains(t, s.Bootstrap(t.Context(), "op@example.com", "weak"), "create first operator")
}

func TestQuotaCommands_FR_US_03_FR_US_04(t *testing.T) {
	s, f := setup()
	a, err := s.CreateUser(t.Context(), operator, "dev@example.com", "", nil)
	require.NoError(t, err)
	user := a.User.ID
	send := func(saga uuid.UUID, p contracts.Payload) contracts.Payload {
		c, err := contracts.NewEnvelope(p, time.Now())
		require.NoError(t, err)
		c.SagaID = saga
		require.NoError(t, s.HandleCommand(t.Context(), c))
		return f.sent[len(f.sent)-1]
	}
	code := func(p contracts.Payload) string { return p.(contracts.QuotaRejected).Code }
	reserve := contracts.ReserveQuota{UserID: user, CPUMillis: 400, MemoryMiB: 100}
	s1, s2, s3 := uuid.New(), uuid.New(), uuid.New()
	require.Equal(t, contracts.QuotaReserved{}, send(s1, reserve))
	require.Equal(t, contracts.QuotaReserved{}, send(s1, reserve), "same saga, new message: no further effect")
	require.Len(t, f.res, 1)
	require.Equal(t, contracts.QuotaReserved{}, send(s2, reserve))
	require.Equal(t, "QUOTA_EXCEEDED", code(send(s3, reserve)))
	release := func(saga uuid.UUID) contracts.Payload {
		return send(uuid.New(), contracts.ReleaseQuota{UserID: user, ReservationSagaID: saga})
	}
	require.Equal(t, contracts.QuotaReleased{}, release(s1))
	require.Equal(t, contracts.QuotaReleased{}, release(s1))
	require.Equal(t, contracts.QuotaReserved{}, send(s3, reserve), "released quota can be used again")

	late := uuid.New()
	release(late)
	require.Equal(t, "RESERVATION_RELEASED", code(send(late, reserve)), "a reservation cannot follow its release")
	require.Equal(t, "USER_NOT_FOUND", code(send(uuid.New(), contracts.ReserveQuota{UserID: uuid.New()})))

	c, err := contracts.NewEnvelope(reserve, time.Now())
	require.NoError(t, err)
	n := len(f.sent)
	require.NoError(t, s.HandleCommand(t.Context(), c))
	require.NoError(t, s.HandleCommand(t.Context(), c))
	require.Equal(t, f.sent[n], f.sent[n+1], "duplicate message gets the stored reply")
	require.ErrorContains(t, s.HandleCommand(t.Context(), contracts.Envelope{Type: "Nope"}), "unknown command")
	f.err = errors.New("db down")
	require.ErrorContains(t, s.HandleCommand(t.Context(), c), "db down")
}
