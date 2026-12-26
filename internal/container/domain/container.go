package domain

import (
	"math"
	"regexp"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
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

var (
	nameRE   = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]{0,62}$`)
	imageRE  = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._:/@-]{0,254}$`)
	envKeyRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	pathRE   = regexp.MustCompile(`^/[^\s#]*$`)

	restartPolicies = []string{"no", "on-failure", "always", "unless-stopped"}
)

const (
	minMemoryMiB = 6 // Docker's own minimum
	maxPorts     = 32
	maxEnv       = 128
)

// NormalizeSpec fills in defaults and validates what a user asked for.
func NormalizeSpec(s contracts.ContainerSpec) (contracts.ContainerSpec, error) {
	if s.RestartPolicy == "" {
		s.RestartPolicy = "unless-stopped"
	}
	if s.SLATarget == 0 {
		s.SLATarget = 99.5
	}
	s.Ports = slices.Clone(s.Ports)
	for i := range s.Ports {
		if s.Ports[i].Protocol == "" {
			s.Ports[i].Protocol = "tcp"
		}
	}
	return s, validate(s)
}

func validate(s contracts.ContainerSpec) error {
	switch {
	case !nameRE.MatchString(s.Name):
		return apperr.Invalid("name", "must be 1-63 lowercase letters, digits, '_', '.' or '-', starting with a letter or digit")
	case !imageRE.MatchString(s.Image):
		return apperr.Invalid("image", "must be an image reference such as nginx:1.27")
	case s.CPUMillis < 10 || s.CPUMillis > math.MaxInt32:
		return apperr.Invalid("cpu_millis", "must be at least 10")
	case s.MemoryMiB < minMemoryMiB || s.MemoryMiB > math.MaxInt32:
		return apperr.Invalid("memory_mib", "must be at least %d", minMemoryMiB)
	case len(s.Ports) > maxPorts:
		return apperr.Invalid("ports", "at most %d ports", maxPorts)
	case len(s.Env) > maxEnv:
		return apperr.Invalid("env", "at most %d variables", maxEnv)
	case !slices.Contains(restartPolicies, s.RestartPolicy):
		return apperr.Invalid("restart_policy", "must be one of %v", restartPolicies)
	case !(s.SLATarget > 0 && s.SLATarget <= 100): // also rejects NaN
		return apperr.Invalid("sla_target", "must be above 0 and at most 100")
	case s.HealthPath != "" && !pathRE.MatchString(s.HealthPath):
		return apperr.Invalid("health_path", "must start with '/'")
	}
	for k := range s.Env {
		if !envKeyRE.MatchString(k) {
			return apperr.Invalid("env", "variable names use letters, digits and '_' and do not start with a digit")
		}
	}
	return validatePorts(s)
}

func validatePorts(s contracts.ContainerSpec) error {
	type binding struct {
		port  int
		proto string
	}
	inside, outside, tcp := map[binding]bool{}, map[binding]bool{}, false
	for _, p := range s.Ports {
		in, out := binding{p.Container, p.Protocol}, binding{p.Host, p.Protocol}
		switch {
		case p.Protocol != "tcp" && p.Protocol != "udp":
			return apperr.Invalid("ports", "protocol must be tcp or udp")
		case p.Container < 1 || p.Container > 65535:
			return apperr.Invalid("ports", "container port must be 1-65535")
		case p.Host != 0 && (p.Host < 1024 || p.Host > 65535):
			return apperr.Invalid("ports", "host port must be 0 (any free port) or 1024-65535")
		case inside[in]:
			return apperr.Invalid("ports", "container port %d/%s is listed twice", p.Container, p.Protocol)
		case p.Host != 0 && outside[out]:
			return apperr.Invalid("ports", "host port %d/%s is listed twice", p.Host, p.Protocol)
		}
		inside[in], outside[out] = true, true
		tcp = tcp || p.Protocol == "tcp"
	}
	if s.HealthPath != "" && !tcp {
		return apperr.Invalid("health_path", "needs at least one tcp port to probe")
	}
	return nil
}
