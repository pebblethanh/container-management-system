// Package domain holds the container state machine and the rules a container
// specification must follow. It does no I/O.
package domain

import (
	"slices"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

// State is a container's place in its lifecycle (FR-CS-04).
type State string

// Container states. RUNNING means "meant to be running": a crashed container
// stays RUNNING, and monitor-service records the downtime.
const (
	Pending  State = "PENDING"
	Creating State = "CREATING"
	Running  State = "RUNNING"
	Stopped  State = "STOPPED"
	Deleting State = "DELETING"
	Deleted  State = "DELETED"
	Failed   State = "FAILED"
)

// States lists every state.
var States = []State{Pending, Creating, Running, Stopped, Deleting, Deleted, Failed}

var transitions = map[State][]State{
	Pending:  {Creating, Failed},
	Creating: {Running, Failed},
	Running:  {Stopped, Deleting, Failed},
	Stopped:  {Running, Deleting, Failed},
	Deleting: {Deleted, Running, Stopped, Failed}, // back to the previous state when a delete is undone
	Failed:   {Deleting},
	Deleted:  nil,
}

// Errors returned by this package.
var (
	ErrInvalidTransition = apperr.New(apperr.KindConflict, "INVALID_STATE", "the container's state does not allow this")
	ErrNotFound          = apperr.New(apperr.KindNotFound, "CONTAINER_NOT_FOUND", "no such container")
	ErrNameTaken         = apperr.New(apperr.KindConflict, "NAME_TAKEN", "you already have a container with this name")
	ErrGone              = apperr.New(apperr.KindConflict, "CONTAINER_GONE", "the container no longer exists in Docker; delete it")
)

// Valid reports whether s is a known state.
func (s State) Valid() bool { return slices.Contains(States, s) }

// CanBecome reports whether the state machine allows s → to.
func (s State) CanBecome(to State) bool { return slices.Contains(transitions[s], to) }
