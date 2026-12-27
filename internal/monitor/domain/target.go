// Package domain holds the rules of monitoring: what container events mean,
// when a container counts as up, and how uptime relates to an SLA. It does no I/O.
package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// ErrNotFound is returned for containers the monitor has never heard of.
var ErrNotFound = apperr.New(apperr.KindNotFound, "CONTAINER_NOT_FOUND", "no such container")

// Expectation is what the user wants a container to be doing.
type Expectation string

// Expectations.
const (
	Pending Expectation = "pending" // has never started
	Running Expectation = "running"
	Stopped Expectation = "stopped" // on purpose
	Removed Expectation = "removed"
)

// Target is the monitor's view of one container, built from its events.
type Target struct {
	ContainerID uuid.UUID
	OwnerID     uuid.UUID
	Expected    Expectation
	Running     bool   // what Docker last reported
	Health      string // Docker's own health check; "none" when there is none
	ProbeURL    string // empty when no health path was declared
	SLATarget   float64
	EventAt     time.Time // of the newest event applied
}

// Effect is what an event means beyond the target's new state.
type Effect struct {
	// DownReason is set when the container just went down (FR-MS-04).
	DownReason string
	// StoppedOnPurpose is set when a failed probe around the event's time was
	// caused by the user stopping the container.
	StoppedOnPurpose bool
	// Restarted is set when the container came back after it had crashed.
	Restarted bool
}

// Apply updates the target with an event. Events of one container arrive in
// order, but after a redelivery an old one may come again; it is ignored.
func (t *Target) Apply(e contracts.ContainerEvent) Effect {
	if e.OccurredAt.Before(t.EventAt) {
		return Effect{}
	}
	if t.ContainerID == uuid.Nil {
		*t = Target{ContainerID: e.ContainerID, Expected: Pending}
	}
	t.OwnerID, t.SLATarget, t.Health, t.EventAt = e.OwnerID, e.SLATarget, e.Health, e.OccurredAt
	t.ProbeURL = ""
	if e.HealthPort != 0 {
		t.ProbeURL = fmt.Sprintf("http://%s:%d%s", e.Host, e.HealthPort, e.HealthPath)
	}

	var out Effect
	switch e.Kind {
	case contracts.EventCreated, contracts.EventHealthChanged:
	case contracts.EventStarted:
		out.Restarted = t.Expected == Running && !t.Running
		t.Running = true
		if e.State != "STOPPED" { // else somebody started it behind the user's back
			t.Expected = Running
		}
	case contracts.EventStopped:
		t.Running, t.Expected = false, Stopped
		out.StoppedOnPurpose = true
	case contracts.EventDied:
		t.Running = false
		if t.Expected == Running {
			out.DownReason = "died"
		}
	case contracts.EventOOM:
		if t.Expected == Running {
			out.DownReason = "oom"
		}
	case contracts.EventRemoved:
		t.Running, t.Expected = false, Removed
	case contracts.EventDriftDetected:
		// Docker and the catalog disagree. What the user wants has not changed, so
		// a container that vanished while it should run counts as down.
		t.Running = e.Detail == "running"
	}
	return out
}

// Result is the outcome of one probe.
type Result string

// Probe results.
const (
	Up       Result = "up"
	Down     Result = "down"
	Excluded Result = "excluded" // counts neither for nor against the uptime
)

// Probe is one container's result for one interval.
type Probe struct {
	ContainerID uuid.UUID
	Result      Result
	Latency     time.Duration // 0 when nothing was measured
	Reason      string
}

// Assess decides a probe from what is already known (FR-MS-01). When only an
// HTTP request can tell, needsHTTP is true. ok is false when the container
// should not be probed at all.
func (t Target) Assess() (p Probe, needsHTTP, ok bool) {
	p = Probe{ContainerID: t.ContainerID, Result: Up}
	switch {
	case t.Expected == Stopped:
		p.Result, p.Reason = Excluded, "stopped by user"
	case t.Expected != Running:
		return p, false, false
	case !t.Running:
		p.Result, p.Reason = Down, "not running"
	case t.Health == "healthy":
	case t.Health == "unhealthy":
		p.Result, p.Reason = Down, "docker reports unhealthy"
	case t.Health == "starting":
		p.Result, p.Reason = Excluded, "starting"
	case t.ProbeURL != "":
		return p, true, true
	}
	return p, false, true
}
