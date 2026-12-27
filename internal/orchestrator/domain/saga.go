// Package domain is the saga engine. Given a saga and what just happened to
// it, the engine decides the saga's next state and the next command to send.
// It does no I/O, so every path can be tested without a broker or a database.
package domain

import (
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// Errors returned by this package and its callers.
var (
	ErrNotFound  = apperr.New(apperr.KindNotFound, "SAGA_NOT_FOUND", "no such saga")
	ErrKeyReused = apperr.New(apperr.KindUnprocessable, "IDEMPOTENCY_KEY_REUSED", "this Idempotency-Key was already used for a different request")
)

// Type names a workflow.
type Type string

// Saga types.
const (
	CreateContainer Type = "CreateContainer"
	DeleteContainer Type = "DeleteContainer"
)

// Types lists every saga type.
var Types = []Type{CreateContainer, DeleteContainer}

// Status is a saga's place in its lifecycle.
type Status string

// Saga statuses. A new saga queues its first command in the transaction that
// stores it, so the PRD's STARTED state is never visible.
const (
	RunningStep    Status = "RUNNING_STEP"
	Completed      Status = "COMPLETED"
	Compensating   Status = "COMPENSATING"
	Compensated    Status = "COMPENSATED"
	NeedsAttention Status = "FAILED_NEEDS_ATTENTION"
)

// Terminal reports whether nothing more will happen to the saga.
func (s Status) Terminal() bool {
	return s == Completed || s == Compensated || s == NeedsAttention
}

// StepStatus is the outcome of one command.
type StepStatus string

// Step statuses.
const (
	StepStarted   StepStatus = "STARTED"
	StepSucceeded StepStatus = "SUCCEEDED"
	StepFailed    StepStatus = "FAILED"
	StepTimedOut  StepStatus = "TIMED_OUT"
)

// Data is what the steps of a saga need to build their commands.
type Data struct {
	Spec contracts.ContainerSpec `json:"spec,omitzero"`
	// For a delete: whose quota to release, and which saga reserved it.
	OwnerID           uuid.UUID `json:"owner_id,omitzero"`
	ReservationSagaID uuid.UUID `json:"reservation_saga_id,omitzero"`
}

// Saga is one running or finished workflow.
type Saga struct {
	ID          uuid.UUID
	Type        Type
	Status      Status
	Step        int // 1-based
	Attempt     int // of the current command
	UserID      uuid.UUID
	ContainerID uuid.UUID
	// OutstandingID is the message ID of the command whose reply is awaited. It
	// is Nil while the saga waits to send the command again.
	OutstandingID uuid.UUID
	// DeadlineAt is when to act without a reply: give up waiting, or send again.
	DeadlineAt time.Time
	Data       Data
	Error      string // why the saga failed; the first failure wins
	RequestID  string
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// New returns a saga that has not sent anything yet.
func New(typ Type, id, user, container uuid.UUID, data Data, requestID string) Saga {
	return Saga{ID: id, Type: typ, UserID: user, ContainerID: container, Data: data, RequestID: requestID}
}

// StepRecord is one row of a saga's history: a command and what became of it.
type StepRecord struct {
	Step       int
	Name       string
	Direction  contracts.Direction
	Status     StepStatus
	Error      string
	Attempt    int
	StartedAt  time.Time
	FinishedAt *time.Time
}
