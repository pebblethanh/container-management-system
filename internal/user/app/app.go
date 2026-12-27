// Package app holds user-service's use cases: accounts, API keys, quotas and
// the quota side of the container sagas.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

// Principal is who an API key belongs to.
type Principal struct {
	KeyID uuid.UUID
	User  domain.User
}

// ReservationStatus is the state of a saga's reservation.
type ReservationStatus string

// Reservation states; None means the saga has no reservation.
const (
	None     ReservationStatus = ""
	Held     ReservationStatus = "held"
	Released ReservationStatus = "released"
)

// Store keeps users, keys and quotas.
type Store interface {
	// Authenticate returns ErrBadKey for unknown and revoked keys.
	Authenticate(ctx context.Context, hash []byte) (Principal, error)
	QuotaAndUsage(ctx context.Context, user uuid.UUID) (domain.Quota, domain.Usage, error)
	SetQuota(ctx context.Context, user uuid.UUID, q domain.Quota) error
	AddKey(ctx context.Context, k domain.APIKey) error
	RevokeKey(ctx context.Context, user, key uuid.UUID) error
	HasOperator(ctx context.Context) (bool, error)
	InTx(ctx context.Context, fn func(Tx) error) error
}

// Tx is a transaction on the store.
type Tx interface {
	CreateUser(ctx context.Context, u domain.User, k domain.APIKey, q domain.Quota) (domain.User, error)
	// LockQuota blocks other reservations of the same user until commit.
	LockQuota(ctx context.Context, user uuid.UUID) (domain.Quota, error)
	Usage(ctx context.Context, user uuid.UUID) (domain.Usage, error)
	Reservation(ctx context.Context, saga uuid.UUID) (ReservationStatus, error)
	Reserve(ctx context.Context, saga, user uuid.UUID, cpuMillis, memoryMiB int) error
	// Release marks the saga's reservation released, recording one when there is
	// none, so a reservation that arrives late is refused.
	Release(ctx context.Context, saga, user uuid.UUID) error
	Begin(ctx context.Context, cmd contracts.Envelope) (duplicate bool, err error)
	Reply(ctx context.Context, cmd contracts.Envelope, p contracts.Payload) error
}

// Service implements the use cases.
type Service struct {
	store        Store
	log          *slog.Logger
	defaultQuota domain.Quota
}

// New returns a Service. New users get defaultQuota.
func New(store Store, log *slog.Logger, defaultQuota domain.Quota) *Service {
	return &Service{store, log, defaultQuota}
}

// Authenticate resolves the hash of an API key.
func (s *Service) Authenticate(ctx context.Context, hash []byte) (Principal, error) {
	return s.store.Authenticate(ctx, hash)
}

// NewAccount is a user with their first key.
type NewAccount struct {
	User      domain.User
	Key       domain.APIKey
	Plaintext string
	Quota     domain.Quota
}

// CreateUser adds a user, their quota and a first API key (FR-US-01).
func (s *Service) CreateUser(ctx context.Context, caller identity.Caller, email string, role identity.Role, quota *domain.Quota) (NewAccount, error) {
	if caller.Role != identity.Operator {
		return NewAccount{}, domain.ErrForbidden
	}
	q := s.defaultQuota
	if quota != nil {
		q = *quota
	}
	return s.createUser(ctx, email, role, q, domain.GenerateKey())
}

func (s *Service) createUser(ctx context.Context, email string, role identity.Role, q domain.Quota, plaintext string) (NewAccount, error) {
	if err := q.Validate(); err != nil {
		return NewAccount{}, err
	}
	uid, err1 := uuid.NewV7()
	kid, err2 := uuid.NewV7()
	if err := errors.Join(err1, err2); err != nil {
		return NewAccount{}, fmt.Errorf("new id: %w", err)
	}
	u, err := domain.NewUser(uid, email, role)
	if err != nil {
		return NewAccount{}, err
	}
	k, err := domain.NewAPIKey(kid, uid, plaintext)
	if err != nil {
		return NewAccount{}, err
	}
	if err := s.store.InTx(ctx, func(tx Tx) error {
		u, err = tx.CreateUser(ctx, u, k, q)
		return err
	}); err != nil {
		return NewAccount{}, err
	}
	s.log.InfoContext(ctx, "user created", "user_id", u.ID, "role", string(u.Role), "key_prefix", k.Prefix)
	return NewAccount{u, k, plaintext, q}, nil
}

// Bootstrap creates the first operator when there is none. The key comes from
// configuration because a generated one would have to be printed, and
// everything a service prints is shipped to Elasticsearch.
func (s *Service) Bootstrap(ctx context.Context, email, plaintext string) error {
	if email == "" || plaintext == "" {
		return nil
	}
	exists, err := s.store.HasOperator(ctx)
	if err != nil || exists {
		return err
	}
	if _, err := s.createUser(ctx, email, identity.Operator, s.defaultQuota, plaintext); err != nil {
		return fmt.Errorf("create first operator: %w", err)
	}
	return nil
}

// CreateAPIKey issues another key for a user. The plaintext is returned once.
func (s *Service) CreateAPIKey(ctx context.Context, caller identity.Caller, user uuid.UUID) (domain.APIKey, string, error) {
	if caller.Role != identity.Operator {
		return domain.APIKey{}, "", domain.ErrForbidden
	}
	id, err := uuid.NewV7()
	if err != nil {
		return domain.APIKey{}, "", fmt.Errorf("new id: %w", err)
	}
	plaintext := domain.GenerateKey()
	k, err := domain.NewAPIKey(id, user, plaintext)
	if err != nil {
		return domain.APIKey{}, "", err
	}
	if err := s.store.AddKey(ctx, k); err != nil {
		return domain.APIKey{}, "", err
	}
	s.log.InfoContext(ctx, "API key created", "user_id", user, "key_prefix", k.Prefix)
	return k, plaintext, nil
}

// RevokeAPIKey disables a key. Gateways may accept it until their cache expires.
func (s *Service) RevokeAPIKey(ctx context.Context, caller identity.Caller, user, key uuid.UUID) error {
	if caller.Role != identity.Operator {
		return domain.ErrForbidden
	}
	if err := s.store.RevokeKey(ctx, user, key); err != nil {
		return err
	}
	s.log.InfoContext(ctx, "API key revoked", "user_id", user, "key_id", key)
	return nil
}

// Quota returns a user's limits and current usage.
func (s *Service) Quota(ctx context.Context, caller identity.Caller, user uuid.UUID) (domain.Quota, domain.Usage, error) {
	if !caller.CanAccess(user) {
		return domain.Quota{}, domain.Usage{}, domain.ErrForbidden
	}
	return s.store.QuotaAndUsage(ctx, user)
}

// SetQuota replaces a user's limits (FR-US-05). Lowering them below current
// usage keeps existing containers and blocks new ones.
func (s *Service) SetQuota(ctx context.Context, caller identity.Caller, user uuid.UUID, q domain.Quota) (domain.Quota, domain.Usage, error) {
	if caller.Role != identity.Operator {
		return domain.Quota{}, domain.Usage{}, domain.ErrForbidden
	}
	if err := q.Validate(); err != nil {
		return domain.Quota{}, domain.Usage{}, err
	}
	if err := s.store.SetQuota(ctx, user, q); err != nil {
		return domain.Quota{}, domain.Usage{}, err
	}
	s.log.InfoContext(ctx, "quota changed", "user_id", user)
	return s.store.QuotaAndUsage(ctx, user)
}

// HandleCommand runs one quota command from a saga (FR-US-03).
func (s *Service) HandleCommand(ctx context.Context, cmd contracts.Envelope) error {
	var handle func(Tx) (contracts.Payload, error)
	switch cmd.Type {
	case contracts.ReserveQuota{}.MessageType():
		p, err := contracts.Decode[contracts.ReserveQuota](cmd)
		if err != nil {
			return err
		}
		handle = func(tx Tx) (contracts.Payload, error) { return reserve(ctx, tx, cmd.SagaID, p) }
	case contracts.ReleaseQuota{}.MessageType():
		p, err := contracts.Decode[contracts.ReleaseQuota](cmd)
		if err != nil {
			return err
		}
		handle = func(tx Tx) (contracts.Payload, error) {
			return contracts.QuotaReleased{}, tx.Release(ctx, p.ReservationSagaID, p.UserID)
		}
	default:
		return fmt.Errorf("unknown command %q", cmd.Type)
	}
	var reply contracts.Payload
	err := s.store.InTx(ctx, func(tx Tx) error {
		if dup, err := tx.Begin(ctx, cmd); err != nil || dup {
			return err
		}
		var err error
		if reply, err = handle(tx); err != nil {
			return err
		}
		return tx.Reply(ctx, cmd, reply)
	})
	if err != nil {
		return fmt.Errorf("handle %s: %w", cmd.Type, err)
	}
	if reply != nil {
		s.log.InfoContext(ctx, "command done", "command", cmd.Type, "reply", reply.MessageType())
	}
	return nil
}

func reserve(ctx context.Context, tx Tx, saga uuid.UUID, p contracts.ReserveQuota) (contracts.Payload, error) {
	reject := func(err error) (contracts.Payload, error) {
		e := apperr.From(err)
		return contracts.QuotaRejected{Failure: contracts.Failure{Code: e.Reason, Message: e.Detail}}, nil
	}
	// The lock comes first: every check below must see the reservations of
	// transactions that held it before.
	quota, err := tx.LockQuota(ctx, p.UserID)
	if errors.Is(err, domain.ErrUserNotFound) {
		return reject(err)
	}
	if err != nil {
		return nil, err
	}
	switch st, err := tx.Reservation(ctx, saga); {
	case err != nil:
		return nil, err
	case st == Held:
		return contracts.QuotaReserved{}, nil
	case st == Released:
		return reject(domain.ErrReleased)
	}
	usage, err := tx.Usage(ctx, p.UserID)
	if err != nil {
		return nil, err
	}
	if err := quota.Allows(usage, p.CPUMillis, p.MemoryMiB); err != nil {
		return reject(err)
	}
	return contracts.QuotaReserved{}, tx.Reserve(ctx, saga, p.UserID, p.CPUMillis, p.MemoryMiB)
}
