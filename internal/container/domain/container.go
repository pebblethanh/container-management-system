package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// Health values reported by Docker.
const (
	HealthNone      = "none"
	HealthStarting  = "starting"
	HealthHealthy   = "healthy"
	HealthUnhealthy = "unhealthy"
)

// Container is one catalog entry.
type Container struct {
	ID             uuid.UUID
	OwnerID        uuid.UUID
	Spec           contracts.ContainerSpec
	State          State
	PreviousState  State
	DeletingSagaID uuid.UUID
	DockerID       string
	Health         string
	CreatedSagaID  uuid.UUID
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// New returns a catalog entry for a container that does not exist in Docker yet.
func New(id, owner, saga uuid.UUID, spec contracts.ContainerSpec) Container {
	return Container{ID: id, OwnerID: owner, Spec: spec, State: Pending, Health: HealthNone, CreatedSagaID: saga}
}

// Host is the container's Docker name, which is also its DNS name on the
// workload network. Deriving it from the ID makes creation idempotent.
func (c Container) Host() string { return "cms-" + c.ID.String() }

// HealthPort is the container port that serves the health path, or 0.
func (c Container) HealthPort() int {
	if c.Spec.HealthPath == "" {
		return 0
	}
	for _, p := range c.Spec.Ports {
		if p.Protocol == "tcp" {
			return p.Container
		}
	}
	return 0
}

// To moves the container to state to, or fails and leaves it unchanged.
func (c *Container) To(to State) error {
	if !c.State.CanBecome(to) {
		return ErrInvalidTransition.WithDetail("container is %s and cannot become %s", c.State, to)
	}
	c.State = to
	return nil
}

// MarkDeleting reserves the container for one delete saga.
func (c *Container) MarkDeleting(saga uuid.UUID) error {
	previous := c.State
	if err := c.To(Deleting); err != nil {
		return err
	}
	c.PreviousState, c.DeletingSagaID = previous, saga
	return nil
}

// RestoreState undoes MarkDeleting. It does nothing when another saga owns the
// delete, or none does.
func (c *Container) RestoreState(saga uuid.UUID) error {
	if c.State != Deleting || c.DeletingSagaID != saga {
		return nil
	}
	if err := c.To(c.PreviousState); err != nil {
		return err
	}
	c.PreviousState, c.DeletingSagaID = "", uuid.Nil
	return nil
}

// Operable reports whether a user may start, stop or restart the container now.
func (c Container) Operable() error {
	if c.State != Running && c.State != Stopped {
		return ErrInvalidTransition.WithDetail("container is %s", c.State)
	}
	return nil
}

// Event describes something that happened to the container.
func (c Container) Event(kind contracts.EventKind, at time.Time) contracts.ContainerEvent {
	return contracts.ContainerEvent{
		Kind: kind, ContainerID: c.ID, OwnerID: c.OwnerID, Name: c.Spec.Name, State: string(c.State),
		Host: c.Host(), HealthPath: c.Spec.HealthPath, HealthPort: c.HealthPort(),
		SLATarget: c.Spec.SLATarget, Health: c.Health, OccurredAt: at.UTC(),
	}
}
