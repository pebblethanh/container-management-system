// Package pg stores the container catalog in Postgres.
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

	"github.com/frozenlake208/container-management-system/internal/container/adapters/pg/sqlcgen"
	"github.com/frozenlake208/container-management-system/internal/container/app"
	"github.com/frozenlake208/container-management-system/internal/container/domain"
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

func toDomain(r sqlcgen.Container) (domain.Container, error) {
	c := domain.Container{
		ID: r.ID, OwnerID: r.OwnerID, State: domain.State(r.State), PreviousState: domain.State(deref(r.PreviousState)),
		DeletingSagaID: deref(r.DeletingSagaID), DockerID: deref(r.DockerID), Health: r.Health,
		CreatedSagaID: deref(r.CreatedSagaID), CreatedAt: r.CreatedAt, UpdatedAt: r.UpdatedAt,
		Spec: contracts.ContainerSpec{
			Name: r.Name, Image: r.Image, CPUMillis: int(r.CpuMillis), MemoryMiB: int(r.MemoryMib),
			HealthPath: deref(r.HealthPath), RestartPolicy: r.RestartPolicy, SLATarget: r.SlaTarget,
		},
	}
	if err := errors.Join(json.Unmarshal(r.Ports, &c.Spec.Ports), json.Unmarshal(r.Env, &c.Spec.Env)); err != nil {
		return c, fmt.Errorf("decode container %s: %w", r.ID, err)
	}
	return c, nil
}

func deref[T any](p *T) (v T) {
	if p != nil {
		v = *p
	}
	return v
}

// orNil returns nil for a zero value, which is stored as NULL.
func orNil[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}
	return &v
}

func one(r sqlcgen.Container, err error) (domain.Container, error) {
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Container{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.Container{}, fmt.Errorf("load container: %w", err)
	}
	return toDomain(r)
}

func many(rows []sqlcgen.Container, err error) ([]domain.Container, error) {
	if err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	out := make([]domain.Container, 0, len(rows))
	for _, r := range rows {
		c, err := toDomain(r)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

// Get implements app.Store.
func (s *Store) Get(ctx context.Context, id uuid.UUID) (domain.Container, error) {
	return one(s.q.GetContainer(ctx, id))
}

// List implements app.Store.
func (s *Store) List(ctx context.Context, f app.Filter) ([]domain.Container, error) {
	p := sqlcgen.ListContainersParams{OwnerID: f.Owner, State: string(f.State), PageLimit: int32(f.Limit)} //nolint:gosec // at most maxPage+1
	if f.Before != nil {
		p.BeforeAt, p.BeforeID = &f.Before.CreatedAt, &f.Before.ID
	}
	return many(s.q.ListContainers(ctx, p))
}

// Active implements app.Store.
func (s *Store) Active(ctx context.Context) ([]domain.Container, error) {
	return many(s.q.ActiveContainers(ctx))
}

// NameTaken implements app.Store.
func (s *Store) NameTaken(ctx context.Context, owner uuid.UUID, name string) (bool, error) {
	taken, err := s.q.NameTaken(ctx, sqlcgen.NameTakenParams{OwnerID: owner, Name: name})
	if err != nil {
		return false, fmt.Errorf("check name: %w", err)
	}
	return taken, nil
}

// Handled implements app.Store.
func (s *Store) Handled(ctx context.Context, id uuid.UUID) (bool, error) {
	done, err := s.q.IsHandled(ctx, id)
	if err != nil {
		return false, fmt.Errorf("check processed message: %w", err)
	}
	return done, nil
}

// LastDockerEvent implements app.Store.
func (s *Store) LastDockerEvent(ctx context.Context) (time.Time, error) {
	t, err := s.q.LastDockerEvent(ctx)
	if err != nil {
		return time.Time{}, fmt.Errorf("last docker event: %w", err)
	}
	if t.Unix() == 0 {
		return time.Time{}, nil
	}
	return t, nil
}

// StateSamples returns cms_container_state: 1 for each container's current
// state and 0 for the others.
func (s *Store) StateSamples(ctx context.Context) ([]observability.Sample, error) {
	rows, err := s.q.ContainerStates(ctx)
	if err != nil {
		return nil, fmt.Errorf("container states: %w", err)
	}
	out := make([]observability.Sample, 0, len(rows)*len(domain.States))
	for _, r := range rows {
		for _, st := range domain.States {
			v := 0.0
			if string(st) == r.State {
				v = 1
			}
			out = append(out, observability.Sample{Value: v, Labels: []string{r.ID.String(), r.OwnerID.String(), string(st)}})
		}
	}
	return out, nil
}

// InTx implements app.Store.
func (s *Store) InTx(ctx context.Context, fn func(app.Tx) error) error {
	return pgutil.InTx(ctx, s.db, func(t pgx.Tx) error { return fn(&tx{t, s.q.WithTx(t)}) })
}

type tx struct {
	tx pgx.Tx
	q  *sqlcgen.Queries
}

func (t *tx) Lock(ctx context.Context, id uuid.UUID) (domain.Container, error) {
	return one(t.q.LockContainer(ctx, id))
}

func (t *tx) Insert(ctx context.Context, c domain.Container) error {
	ports, err1 := json.Marshal(c.Spec.Ports)
	env, err2 := json.Marshal(c.Spec.Env)
	if err := errors.Join(err1, err2); err != nil {
		return fmt.Errorf("encode container: %w", err)
	}
	err := t.q.InsertContainer(ctx, sqlcgen.InsertContainerParams{
		ID: c.ID, OwnerID: c.OwnerID, Name: c.Spec.Name, Image: c.Spec.Image, State: string(c.State), Health: c.Health,
		CpuMillis: int32(c.Spec.CPUMillis), MemoryMib: int32(c.Spec.MemoryMiB), //nolint:gosec // bounded by ContainerSpec.Normalize
		Ports: ports, Env: env, HealthPath: orNil(c.Spec.HealthPath), RestartPolicy: c.Spec.RestartPolicy,
		SlaTarget: c.Spec.SLATarget, CreatedSagaID: orNil(c.CreatedSagaID),
	})
	if pgutil.IsUniqueViolation(err, "containers_owner_name") {
		return domain.ErrNameTaken
	}
	if err != nil {
		return fmt.Errorf("insert container: %w", err)
	}
	return nil
}

func (t *tx) Update(ctx context.Context, c domain.Container) error {
	ports, err := json.Marshal(c.Spec.Ports)
	if err != nil {
		return fmt.Errorf("encode ports: %w", err)
	}
	err = t.q.UpdateContainer(ctx, sqlcgen.UpdateContainerParams{
		ID: c.ID, State: string(c.State), PreviousState: orNil(string(c.PreviousState)), DeletingSagaID: orNil(c.DeletingSagaID),
		DockerID: orNil(c.DockerID), Health: c.Health, Ports: ports,
	})
	if err != nil {
		return fmt.Errorf("update container: %w", err)
	}
	return nil
}

func (t *tx) Publish(ctx context.Context, e contracts.ContainerEvent) error {
	detail, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	n, err := t.q.InsertEvent(ctx, sqlcgen.InsertEventParams{ContainerID: e.ContainerID, Type: string(e.Kind), Detail: detail, OccurredAt: e.OccurredAt})
	if err != nil {
		return fmt.Errorf("record event: %w", err)
	}
	if n == 0 {
		return nil
	}
	env, err := contracts.NewEnvelope(e, e.OccurredAt)
	if err != nil {
		return err
	}
	return outbox.Add(ctx, t.tx, contracts.TopicContainerEvents, e.ContainerID.String(), env, "")
}

func (t *tx) Begin(ctx context.Context, cmd contracts.Envelope) (bool, error) {
	return idempotency.Begin(ctx, t.tx, cmd)
}

func (t *tx) Reply(ctx context.Context, cmd contracts.Envelope, p contracts.Payload) error {
	return idempotency.Reply(ctx, t.tx, contracts.TopicContainerReplies, cmd, p)
}
