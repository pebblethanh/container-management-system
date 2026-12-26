// Package app holds container-service's use cases: user actions, saga commands,
// Docker events, stats and reconciliation.
package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// Errors a Docker port reports.
var (
	ErrNoContainer   = apperr.New(apperr.KindNotFound, "NO_DOCKER_CONTAINER", "Docker has no such container")
	ErrImageNotFound = apperr.New(apperr.KindUnprocessable, "IMAGE_NOT_FOUND", "the image does not exist or needs credentials")
	ErrDocker        = apperr.New(apperr.KindUnprocessable, "DOCKER_ERROR", "Docker refused the operation")
	ErrDockerDown    = apperr.New(apperr.KindUnavailable, "DOCKER_UNAVAILABLE", "the Docker Engine cannot be reached")
	ErrExited        = apperr.New(apperr.KindUnprocessable, "CONTAINER_EXITED", "the container exited as soon as it started")
)

// Runtime is what Docker knows about a container.
type Runtime struct {
	ContainerID uuid.UUID
	DockerID    string
	Running     bool
	Restarting  bool
	Health      string
	ExitCode    int
	Ports       []contracts.Port
}

// Sample is one raw reading of a container's counters.
type Sample struct {
	At          time.Time
	CPUNanos    uint64
	MemoryBytes uint64
	MemoryLimit uint64
	NetworkRx   uint64
	NetworkTx   uint64
}

// DockerEvent is one entry of the Docker events stream.
type DockerEvent struct {
	ContainerID uuid.UUID
	Action      string // start, die, oom or health_status
	Health      string
	ExitCode    *int
	At          time.Time
}

// Docker is the container runtime. ref is a Docker name or ID.
type Docker interface {
	EnsureImage(ctx context.Context, image string) error
	// Create is idempotent: it returns the existing container when c.Host() is taken.
	Create(ctx context.Context, c domain.Container) (dockerID string, err error)
	Start(ctx context.Context, ref string) error
	Stop(ctx context.Context, ref string, timeout time.Duration) error
	Restart(ctx context.Context, ref string, timeout time.Duration) error
	// Remove succeeds when there is nothing to remove.
	Remove(ctx context.Context, ref string) error
	Inspect(ctx context.Context, ref string) (Runtime, error)
	List(ctx context.Context) ([]Runtime, error)
	Sample(ctx context.Context, ref string) (Sample, error)
	Logs(ctx context.Context, ref string, tail int, follow bool, emit func(stream, line string) error) error
	// Events calls handle for each event after since until ctx ends or handle fails.
	Events(ctx context.Context, since time.Time, handle func(context.Context, DockerEvent) error) error
}

// Filter selects a page of containers. A nil Owner means every owner.
type Filter struct {
	Owner  *uuid.UUID
	State  domain.State
	Limit  int
	Before *Cursor
}

// Cursor is a position in the newest-first container list.
type Cursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// Store is the container catalog.
type Store interface {
	Get(ctx context.Context, id uuid.UUID) (domain.Container, error)
	List(ctx context.Context, f Filter) ([]domain.Container, error)
	// Active returns the containers Docker should have: RUNNING and STOPPED.
	Active(ctx context.Context) ([]domain.Container, error)
	NameTaken(ctx context.Context, owner uuid.UUID, name string) (bool, error)
	// Handled reports whether a message was already processed.
	Handled(ctx context.Context, messageID uuid.UUID) (bool, error)
	// LastDockerEvent returns when the newest recorded Docker event happened.
	LastDockerEvent(ctx context.Context) (time.Time, error)
	InTx(ctx context.Context, fn func(Tx) error) error
}

// Tx is a catalog transaction. State changes, events and replies made through
// it commit together.
type Tx interface {
	// Lock loads a container and blocks other transactions from changing it.
	Lock(ctx context.Context, id uuid.UUID) (domain.Container, error)
	// Insert adds c unless its ID exists. It fails with ErrNameTaken when the
	// owner has a live container of that name.
	Insert(ctx context.Context, c domain.Container) error
	Update(ctx context.Context, c domain.Container) error
	// Publish records an event and queues it for Kafka. Repeats are ignored.
	Publish(ctx context.Context, e contracts.ContainerEvent) error
	// Begin claims a command; true means it was handled before.
	Begin(ctx context.Context, cmd contracts.Envelope) (duplicate bool, err error)
	Reply(ctx context.Context, cmd contracts.Envelope, p contracts.Payload) error
}

// Config tunes the service.
type Config struct {
	PullTimeout   time.Duration
	StopTimeout   time.Duration
	StatsInterval time.Duration
	StatsWorkers  int
}

// Service implements the use cases.
type Service struct {
	store   Store
	docker  Docker
	log     *slog.Logger
	cfg     Config
	now     func() time.Time
	intents *intents
	stats   *statsCache
	drift   *driftLog
}

// New returns a Service.
func New(store Store, docker Docker, log *slog.Logger, cfg Config, m Metrics) *Service {
	return &Service{
		store: store, docker: docker, log: log, cfg: cfg, now: time.Now,
		intents: &intents{}, stats: &statsCache{}, drift: &driftLog{metrics: m},
	}
}
