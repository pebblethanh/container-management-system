// Package pg stores users, API keys and quotas in Postgres.
package pg

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/frozenlake208/container-management-system/internal/user/adapters/pg/sqlcgen"
	"github.com/frozenlake208/container-management-system/internal/user/app"
	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/idempotency"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

// Store implements app.Store.
type Store struct {
	db *pgxpool.Pool
	q  *sqlcgen.Queries
}

// New returns a Store on db.
func New(db *pgxpool.Pool) *Store { return &Store{db, sqlcgen.New(db)} }

// Authenticate implements app.Store.
func (s *Store) Authenticate(ctx context.Context, hash []byte) (app.Principal, error) {
	r, err := s.q.Authenticate(ctx, hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return app.Principal{}, domain.ErrBadKey
	}
	if err != nil {
		return app.Principal{}, fmt.Errorf("look up API key: %w", err)
	}
	return app.Principal{KeyID: r.KeyID, User: domain.User{ID: r.ID, Email: r.Email, Role: identity.Role(r.Role), CreatedAt: r.CreatedAt}}, nil
}

func toQuota(r sqlcgen.Quota, err error) (domain.Quota, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Quota{}, domain.ErrUserNotFound
	}
	if err != nil {
		return domain.Quota{}, fmt.Errorf("load quota: %w", err)
	}
	return domain.Quota{MaxContainers: int(r.MaxContainers), MaxCPUMillis: int(r.MaxCpuMillis), MaxMemoryMiB: int(r.MaxMemoryMib)}, nil
}

func toUsage(r sqlcgen.UsageRow, err error) (domain.Usage, error) {
	if err != nil {
		return domain.Usage{}, fmt.Errorf("sum reservations: %w", err)
	}
	return domain.Usage{Containers: int(r.Containers), CPUMillis: int(r.CpuMillis), MemoryMiB: int(r.MemoryMib)}, nil
}

// QuotaAndUsage implements app.Store.
func (s *Store) QuotaAndUsage(ctx context.Context, user uuid.UUID) (domain.Quota, domain.Usage, error) {
	q, err := toQuota(s.q.GetQuota(ctx, user))
	if err != nil {
		return q, domain.Usage{}, err
	}
	u, err := toUsage(s.q.Usage(ctx, user))
	return q, u, err
}

// SetQuota implements app.Store.
func (s *Store) SetQuota(ctx context.Context, user uuid.UUID, q domain.Quota) error {
	n, err := s.q.UpdateQuota(ctx, sqlcgen.UpdateQuotaParams{
		UserID: user, MaxContainers: int32(q.MaxContainers), MaxCpuMillis: int32(q.MaxCPUMillis), MaxMemoryMib: int32(q.MaxMemoryMiB), //nolint:gosec // bounded by Quota.Validate
	})
	if err != nil {
		return fmt.Errorf("update quota: %w", err)
	}
	if n == 0 {
		return domain.ErrUserNotFound
	}
	return nil
}

// AddKey implements app.Store.
func (s *Store) AddKey(ctx context.Context, k domain.APIKey) error { return addKey(ctx, s.q, k) }

func addKey(ctx context.Context, q *sqlcgen.Queries, k domain.APIKey) error {
	n, err := q.InsertKey(ctx, sqlcgen.InsertKeyParams{ID: k.ID, UserID: k.UserID, KeyHash: k.Hash, Prefix: k.Prefix})
	if err != nil {
		return fmt.Errorf("store API key: %w", err)
	}
	if n == 0 {
		return domain.ErrUserNotFound
	}
	return nil
}

// RevokeKey implements app.Store.
func (s *Store) RevokeKey(ctx context.Context, user, key uuid.UUID) error {
	n, err := s.q.RevokeKey(ctx, sqlcgen.RevokeKeyParams{ID: key, UserID: user})
	if err != nil {
		return fmt.Errorf("revoke API key: %w", err)
	}
	if n == 0 {
		return domain.ErrKeyNotFound
	}
	return nil
}

// HasOperator implements app.Store.
func (s *Store) HasOperator(ctx context.Context) (bool, error) {
	ok, err := s.q.HasOperator(ctx)
	if err != nil {
		return false, fmt.Errorf("look for an operator: %w", err)
	}
	return ok, nil
}

// InTx implements app.Store.
func (s *Store) InTx(ctx context.Context, fn func(app.Tx) error) error {
	return pgutil.InTx(ctx, s.db, func(t pgx.Tx) error { return fn(&tx{t, s.q.WithTx(t)}) })
}

type tx struct {
	tx pgx.Tx
	q  *sqlcgen.Queries
}

func (t *tx) CreateUser(ctx context.Context, u domain.User, k domain.APIKey, q domain.Quota) (domain.User, error) {
	var err error
	u.CreatedAt, err = t.q.InsertUser(ctx, sqlcgen.InsertUserParams{ID: u.ID, Email: u.Email, Role: string(u.Role)})
	if pgutil.IsUniqueViolation(err, "users_email") {
		return u, domain.ErrEmailTaken
	}
	if err != nil {
		return u, fmt.Errorf("insert user: %w", err)
	}
	if err := t.q.InsertQuota(ctx, sqlcgen.InsertQuotaParams{
		UserID: u.ID, MaxContainers: int32(q.MaxContainers), MaxCpuMillis: int32(q.MaxCPUMillis), MaxMemoryMib: int32(q.MaxMemoryMiB), //nolint:gosec // bounded by Quota.Validate
	}); err != nil {
		return u, fmt.Errorf("insert quota: %w", err)
	}
	return u, addKey(ctx, t.q, k)
}

func (t *tx) LockQuota(ctx context.Context, user uuid.UUID) (domain.Quota, error) {
	return toQuota(t.q.LockQuota(ctx, user))
}

func (t *tx) Usage(ctx context.Context, user uuid.UUID) (domain.Usage, error) {
	return toUsage(t.q.Usage(ctx, user))
}

func (t *tx) Reservation(ctx context.Context, saga uuid.UUID) (app.ReservationStatus, error) {
	st, err := t.q.ReservationStatus(ctx, saga)
	if errors.Is(err, pgx.ErrNoRows) {
		return app.None, nil
	}
	if err != nil {
		return app.None, fmt.Errorf("load reservation: %w", err)
	}
	return app.ReservationStatus(st), nil
}

func (t *tx) Reserve(ctx context.Context, saga, user uuid.UUID, cpuMillis, memoryMiB int) error {
	if err := t.q.InsertReservation(ctx, sqlcgen.InsertReservationParams{
		SagaID: saga, UserID: user, CpuMillis: int32(cpuMillis), MemoryMib: int32(memoryMiB), //nolint:gosec // within an int32 quota
	}); err != nil {
		return fmt.Errorf("reserve quota: %w", err)
	}
	return nil
}

func (t *tx) Release(ctx context.Context, saga, user uuid.UUID) error {
	if err := t.q.ReleaseReservation(ctx, sqlcgen.ReleaseReservationParams{SagaID: saga, UserID: user}); err != nil {
		return fmt.Errorf("release quota: %w", err)
	}
	return nil
}

func (t *tx) Begin(ctx context.Context, cmd contracts.Envelope) (bool, error) {
	return idempotency.Begin(ctx, t.tx, cmd)
}

func (t *tx) Reply(ctx context.Context, cmd contracts.Envelope, p contracts.Payload) error {
	return idempotency.Reply(ctx, t.tx, contracts.TopicQuotaReplies, cmd, p)
}
