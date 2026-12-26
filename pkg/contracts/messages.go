package contracts

import (
	"time"

	"github.com/google/uuid"
)

// Port maps a container port to a host port. Host 0 asks for any free port.
type Port struct {
	Container int    `json:"container"`
	Host      int    `json:"host"`
	Protocol  string `json:"protocol"`
}

// ContainerSpec is what a user asks for.
type ContainerSpec struct {
	Name          string            `json:"name"`
	Image         string            `json:"image"`
	CPUMillis     int               `json:"cpu_millis"`
	MemoryMiB     int               `json:"memory_mib"`
	Ports         []Port            `json:"ports"`
	Env           map[string]string `json:"env"`
	HealthPath    string            `json:"health_path"`
	RestartPolicy string            `json:"restart_policy"`
	SLATarget     float64           `json:"sla_target"`
}

// Failure explains why a command failed.
type Failure struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Retryable is false when repeating the command cannot help.
	Retryable bool `json:"retryable"`
}

// Failed marks payloads that report a failed command.
type Failed interface {
	Payload
	Reason() Failure
}

// Reason implements Failed for every payload that embeds Failure.
func (f Failure) Reason() Failure { return f }

// Quota commands and replies.
type (
	// ReserveQuota asks to hold resources under the envelope's saga ID.
	ReserveQuota struct {
		UserID      uuid.UUID `json:"user_id"`
		ContainerID uuid.UUID `json:"container_id"`
		CPUMillis   int       `json:"cpu_millis"`
		MemoryMiB   int       `json:"memory_mib"`
	}
	// ReleaseQuota gives back the reservation made by ReservationSagaID, which
	// for a delete is the saga that created the container.
	ReleaseQuota struct {
		UserID            uuid.UUID `json:"user_id"`
		ReservationSagaID uuid.UUID `json:"reservation_saga_id"`
	}
	// QuotaReserved confirms a reservation.
	QuotaReserved struct{}
	// QuotaRejected refuses a reservation.
	QuotaRejected struct{ Failure }
	// QuotaReleased confirms a release.
	QuotaReleased struct{}
)

// Container commands.
type (
	// PullImage registers the container and makes its image available.
	PullImage struct {
		ContainerID uuid.UUID     `json:"container_id"`
		OwnerID     uuid.UUID     `json:"owner_id"`
		Spec        ContainerSpec `json:"spec"`
	}
	// CreateContainer creates the Docker container.
	CreateContainer struct {
		ContainerID uuid.UUID `json:"container_id"`
	}
	// StartContainer starts the Docker container.
	StartContainer struct {
		ContainerID uuid.UUID `json:"container_id"`
	}
	// StopContainer undoes StartContainer.
	StopContainer struct {
		ContainerID    uuid.UUID `json:"container_id"`
		TimeoutSeconds int       `json:"timeout_seconds"`
	}
	// RemoveContainer removes the Docker container and moves the catalog entry
	// to FinalState: DELETED for a delete, FAILED for an undone create.
	RemoveContainer struct {
		ContainerID uuid.UUID `json:"container_id"`
		Force       bool      `json:"force"`
		FinalState  string    `json:"final_state"`
	}
	// MarkDeleting blocks other operations on the container.
	MarkDeleting struct {
		ContainerID uuid.UUID `json:"container_id"`
	}
	// RestoreState undoes MarkDeleting.
	RestoreState struct {
		ContainerID uuid.UUID `json:"container_id"`
	}
)

// Container replies.
type (
	// ImagePulled answers PullImage.
	ImagePulled struct{}
	// ImagePullFailed answers PullImage.
	ImagePullFailed struct{ Failure }
	// ContainerCreated answers CreateContainer.
	ContainerCreated struct {
		DockerID string `json:"docker_id"`
	}
	// ContainerCreateFailed answers CreateContainer.
	ContainerCreateFailed struct{ Failure }
	// ContainerStarted answers StartContainer.
	ContainerStarted struct{}
	// ContainerStartFailed answers StartContainer.
	ContainerStartFailed struct{ Failure }
	// ContainerStopped answers StopContainer.
	ContainerStopped struct{}
	// ContainerStopFailed answers StopContainer.
	ContainerStopFailed struct{ Failure }
	// ContainerRemoved answers RemoveContainer.
	ContainerRemoved struct{}
	// ContainerRemoveFailed answers RemoveContainer.
	ContainerRemoveFailed struct{ Failure }
	// Marked answers MarkDeleting with whose reservation to release.
	Marked struct {
		OwnerID           uuid.UUID `json:"owner_id"`
		ReservationSagaID uuid.UUID `json:"reservation_saga_id"`
	}
	// MarkDeletingFailed answers MarkDeleting.
	MarkDeletingFailed struct{ Failure }
	// StateRestored answers RestoreState.
	StateRestored struct{}
	// RestoreStateFailed answers RestoreState.
	RestoreStateFailed struct{ Failure }
)

// EventKind names something that happened to a container.
type EventKind string

// Container event kinds.
const (
	EventCreated       EventKind = "created"
	EventStarted       EventKind = "started"
	EventStopped       EventKind = "stopped"
	EventDied          EventKind = "died"
	EventOOM           EventKind = "oom"
	EventHealthChanged EventKind = "health_changed"
	EventRemoved       EventKind = "removed"
	EventDriftDetected EventKind = "drift_detected"
)

// ContainerEvent is published for every container state change. It carries
// enough about the container for a consumer to build its own view without
// calling back.
type ContainerEvent struct {
	Kind        EventKind `json:"kind"`
	ContainerID uuid.UUID `json:"container_id"`
	OwnerID     uuid.UUID `json:"owner_id"`
	Name        string    `json:"name"`
	State       string    `json:"state"`
	// Host is the container's DNS name on the workload network.
	Host       string  `json:"host"`
	HealthPath string  `json:"health_path"`
	HealthPort int     `json:"health_port"`
	SLATarget  float64 `json:"sla_target"`
	// Health is Docker's own health status: none, starting, healthy or unhealthy.
	Health     string    `json:"health"`
	ExitCode   *int      `json:"exit_code,omitempty"`
	Detail     string    `json:"detail,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

// MessageType implements Payload. The kind is part of the payload.
func (e ContainerEvent) MessageType() string { return "ContainerEvent" }

// MessageType implementations for commands and replies.

func (ReserveQuota) MessageType() string          { return "ReserveQuota" }
func (ReleaseQuota) MessageType() string          { return "ReleaseQuota" }
func (QuotaReserved) MessageType() string         { return "QuotaReserved" }
func (QuotaRejected) MessageType() string         { return "QuotaRejected" }
func (QuotaReleased) MessageType() string         { return "QuotaReleased" }
func (PullImage) MessageType() string             { return "PullImage" }
func (CreateContainer) MessageType() string       { return "CreateContainer" }
func (StartContainer) MessageType() string        { return "StartContainer" }
func (StopContainer) MessageType() string         { return "StopContainer" }
func (RemoveContainer) MessageType() string       { return "RemoveContainer" }
func (MarkDeleting) MessageType() string          { return "MarkDeleting" }
func (RestoreState) MessageType() string          { return "RestoreState" }
func (ImagePulled) MessageType() string           { return "ImagePulled" }
func (ImagePullFailed) MessageType() string       { return "ImagePullFailed" }
func (ContainerCreated) MessageType() string      { return "ContainerCreated" }
func (ContainerCreateFailed) MessageType() string { return "ContainerCreateFailed" }
func (ContainerStarted) MessageType() string      { return "ContainerStarted" }
func (ContainerStartFailed) MessageType() string  { return "ContainerStartFailed" }
func (ContainerStopped) MessageType() string      { return "ContainerStopped" }
func (ContainerStopFailed) MessageType() string   { return "ContainerStopFailed" }
func (ContainerRemoved) MessageType() string      { return "ContainerRemoved" }
func (ContainerRemoveFailed) MessageType() string { return "ContainerRemoveFailed" }
func (Marked) MessageType() string                { return "Marked" }
func (MarkDeletingFailed) MessageType() string    { return "MarkDeletingFailed" }
func (StateRestored) MessageType() string         { return "StateRestored" }
func (RestoreStateFailed) MessageType() string    { return "RestoreStateFailed" }

// FailureOf returns the failure carried by a …Failed or QuotaRejected reply.
func FailureOf(e Envelope) (Failure, bool, error) {
	switch e.Type {
	case "QuotaRejected", "ImagePullFailed", "ContainerCreateFailed", "ContainerStartFailed",
		"ContainerStopFailed", "ContainerRemoveFailed", "MarkDeletingFailed", "RestoreStateFailed":
		f, err := decodeFailure(e)
		return f, true, err
	}
	return Failure{}, false, nil
}
