package domain

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// MaxAttempts bounds compensations (FR-OR-04).
const MaxAttempts = 10

const (
	firstBackoff = time.Second
	maxBackoff   = time.Minute
)

// Timeouts are how long to wait for a reply (FR-OR-03).
type Timeouts struct {
	Step time.Duration
	Pull time.Duration
}

type retryPolicy int

const (
	// undoOnFailure compensates as soon as the step fails or times out.
	undoOnFailure retryPolicy = iota
	// retryThenUndo repeats the step. Only when the participant has refused it
	// for good MaxAttempts times, which means it had no effect, is the saga undone.
	retryThenUndo
	// retryForever is for steps after the point of no return.
	retryForever
)

type builder func(Saga) contracts.Payload

// stepDef describes one step of a workflow.
type stepDef struct {
	topic    string
	command  builder
	replies  string // type of the successful reply
	undo     builder
	onReply  func(*Saga, contracts.Envelope) error
	policy   retryPolicy
	longWait bool
	// undoOnTimeout marks an undo that is needed only when the step timed out:
	// after a refusal there is nothing to undo.
	undoOnTimeout bool
}

var workflows = map[Type][]stepDef{
	CreateContainer: {
		{
			topic: contracts.TopicQuotaCommands, replies: contracts.QuotaReserved{}.MessageType(),
			command: func(s Saga) contracts.Payload {
				return contracts.ReserveQuota{UserID: s.UserID, ContainerID: s.ContainerID, CPUMillis: s.Data.Spec.CPUMillis, MemoryMiB: s.Data.Spec.MemoryMiB}
			},
			undo: func(s Saga) contracts.Payload {
				return contracts.ReleaseQuota{UserID: s.UserID, ReservationSagaID: s.ID}
			},
		},
		{
			topic: contracts.TopicContainerCommands, replies: contracts.ImagePulled{}.MessageType(), longWait: true,
			command: func(s Saga) contracts.Payload {
				return contracts.PullImage{ContainerID: s.ContainerID, OwnerID: s.UserID, Spec: s.Data.Spec}
			},
			// The cached image is harmless, but a pull that finishes late would leave
			// the container's catalog entry PENDING for ever.
			undo: removeFailed, undoOnTimeout: true,
		},
		{
			topic: contracts.TopicContainerCommands, replies: contracts.ContainerCreated{}.MessageType(),
			command: func(s Saga) contracts.Payload { return contracts.CreateContainer{ContainerID: s.ContainerID} },
			undo:    removeFailed,
		},
		{
			topic: contracts.TopicContainerCommands, replies: contracts.ContainerStarted{}.MessageType(),
			command: func(s Saga) contracts.Payload { return contracts.StartContainer{ContainerID: s.ContainerID} },
			undo: func(s Saga) contracts.Payload {
				return contracts.StopContainer{ContainerID: s.ContainerID, TimeoutSeconds: 1}
			},
		},
		// PRD step 5, registering the monitoring, is the "started" event that
		// container-service publishes. It has no reply to wait for.
	},
	DeleteContainer: {
		{
			topic: contracts.TopicContainerCommands, replies: contracts.Marked{}.MessageType(),
			command: func(s Saga) contracts.Payload { return contracts.MarkDeleting{ContainerID: s.ContainerID} },
			undo:    func(s Saga) contracts.Payload { return contracts.RestoreState{ContainerID: s.ContainerID} },
			onReply: func(s *Saga, r contracts.Envelope) error {
				m, err := contracts.Decode[contracts.Marked](r)
				s.Data.OwnerID, s.Data.ReservationSagaID = m.OwnerID, m.ReservationSagaID
				return err
			},
		},
		{
			topic: contracts.TopicContainerCommands, replies: contracts.ContainerRemoved{}.MessageType(), policy: retryThenUndo,
			command: func(s Saga) contracts.Payload {
				return contracts.RemoveContainer{ContainerID: s.ContainerID, Force: true, FinalState: "DELETED"}
			},
		},
		{
			topic: contracts.TopicQuotaCommands, replies: contracts.QuotaReleased{}.MessageType(), policy: retryForever,
			command: func(s Saga) contracts.Payload {
				return contracts.ReleaseQuota{UserID: s.Data.OwnerID, ReservationSagaID: s.Data.ReservationSagaID}
			},
		},
	},
}

func removeFailed(s Saga) contracts.Payload {
	return contracts.RemoveContainer{ContainerID: s.ContainerID, Force: true, FinalState: "FAILED"}
}

// Outgoing is a command to send.
type Outgoing struct {
	Topic, Key string
	Envelope   contracts.Envelope
	Attempt    int
}

// Result closes the history entry of the command that was outstanding.
type Result struct {
	Status StepStatus
	Reply  *contracts.Envelope
	Error  string
}

// Transition is what the engine decided. The caller must store the saga, the
// result and the command in one transaction (FR-OR-02).
type Transition struct {
	Result *Result
	Send   *Outgoing
}

// Engine runs every workflow.
type Engine struct{ timeouts Timeouts }

// NewEngine returns an engine with the given step timeouts.
func NewEngine(t Timeouts) Engine { return Engine{t} }

// Start sends the first command.
func (e Engine) Start(s *Saga, now time.Time) (Transition, error) {
	s.Status, s.CreatedAt = RunningStep, now
	return e.enter(s, 1, now)
}

// OnReply applies a reply. It returns false, and changes nothing, for a reply
// to a command the saga no longer waits for.
func (e Engine) OnReply(s *Saga, r contracts.Envelope, now time.Time) (Transition, bool, error) {
	if s.Status.Terminal() || s.OutstandingID == uuid.Nil || r.CausationID != s.OutstandingID {
		return Transition{}, false, nil
	}
	f, failed, err := contracts.FailureOf(r)
	if err != nil {
		return Transition{}, false, err
	}
	var t Transition
	res := &Result{Status: StepSucceeded, Reply: &r}
	if failed {
		res.Status, res.Error = StepFailed, f.Code+": "+f.Message
		t, err = e.failed(s, res.Error, f.Retryable, false, now)
	} else {
		t, err = e.succeeded(s, r, now)
	}
	t.Result = res
	return t, true, err
}

// OnDeadline acts when DeadlineAt has passed: it gives up on the outstanding
// command, or sends the one that was waiting to be retried.
func (e Engine) OnDeadline(s *Saga, now time.Time) (Transition, bool, error) {
	if s.Status.Terminal() || now.Before(s.DeadlineAt) {
		return Transition{}, false, nil
	}
	if s.OutstandingID == uuid.Nil {
		t, err := e.send(s, now)
		return t, true, err
	}
	msg := fmt.Sprintf("STEP_TIMEOUT: no reply to step %d within %s", s.Step, e.timeout(*s))
	t, err := e.failed(s, msg, true, true, now)
	t.Result = &Result{Status: StepTimedOut, Error: msg}
	return t, true, err
}

func (e Engine) succeeded(s *Saga, r contracts.Envelope, now time.Time) (Transition, error) {
	if s.Status == Compensating {
		return e.compensateFrom(s, s.Step-1, false, now)
	}
	def := workflows[s.Type][s.Step-1]
	if r.Type != def.replies {
		return Transition{}, fmt.Errorf("step %d of %s: unexpected reply %s", s.Step, s.Type, r.Type)
	}
	if def.onReply != nil {
		if err := def.onReply(s, r); err != nil {
			return Transition{}, err
		}
	}
	if s.Step == len(workflows[s.Type]) {
		finish(s, Completed, now)
		return Transition{}, nil
	}
	return e.enter(s, s.Step+1, now)
}

func (e Engine) failed(s *Saga, reason string, retryable, timedOut bool, now time.Time) (Transition, error) {
	if s.Status == Compensating {
		if s.Attempt >= MaxAttempts {
			s.Error += fmt.Sprintf("; undoing step %d failed: %s", s.Step, reason)
			finish(s, NeedsAttention, now)
			return Transition{}, nil
		}
		retryLater(s, now)
		return Transition{}, nil
	}
	switch workflows[s.Type][s.Step-1].policy {
	case retryForever:
		retryLater(s, now)
		return Transition{}, nil
	case retryThenUndo:
		if retryable || s.Attempt < MaxAttempts {
			retryLater(s, now)
			return Transition{}, nil
		}
	case undoOnFailure:
	}
	s.Error = reason
	s.Status = Compensating
	if timedOut {
		// The step may have happened after all, so it is undone as well.
		return e.compensateFrom(s, s.Step, true, now)
	}
	return e.compensateFrom(s, s.Step-1, false, now)
}

// compensateFrom undoes the last step at or before step that has an undo.
func (e Engine) compensateFrom(s *Saga, step int, timedOut bool, now time.Time) (Transition, error) {
	for i := step; i >= 1; i-- {
		def := workflows[s.Type][i-1]
		if def.undo != nil && (!def.undoOnTimeout || timedOut && i == step) {
			return e.enter(s, i, now)
		}
	}
	finish(s, Compensated, now)
	return Transition{}, nil
}

func (e Engine) enter(s *Saga, step int, now time.Time) (Transition, error) {
	s.Step, s.Attempt = step, 1
	return e.send(s, now)
}

func (e Engine) send(s *Saga, now time.Time) (Transition, error) {
	def := workflows[s.Type][s.Step-1]
	build, dir := def.command, contracts.Forward
	if s.Status == Compensating {
		build, dir = def.undo, contracts.Compensate
	}
	env, err := contracts.NewEnvelope(build(*s), now)
	if err != nil {
		return Transition{}, err
	}
	env.SagaID, env.Step, env.Direction = s.ID, s.Step, dir
	// Commands for one user or container share a partition, so an undo is never
	// handled before the command it undoes.
	key := s.ContainerID
	if def.topic == contracts.TopicQuotaCommands {
		key = s.UserID
		if s.Type == DeleteContainer {
			key = s.Data.OwnerID
		}
	}
	s.OutstandingID, s.UpdatedAt = env.MessageID, now
	s.DeadlineAt = now.Add(e.timeout(*s))
	return Transition{Send: &Outgoing{Topic: def.topic, Key: key.String(), Envelope: env, Attempt: s.Attempt}}, nil
}

func (e Engine) timeout(s Saga) time.Duration {
	if s.Status == RunningStep && workflows[s.Type][s.Step-1].longWait {
		return e.timeouts.Pull
	}
	return e.timeouts.Step
}

// retryLater waits 1, 2, 4 … 60 seconds before the command is sent again.
func retryLater(s *Saga, now time.Time) {
	wait := maxBackoff
	if s.Attempt <= 6 {
		wait = min(firstBackoff<<(s.Attempt-1), maxBackoff)
	}
	s.Attempt++
	s.OutstandingID, s.DeadlineAt, s.UpdatedAt = uuid.Nil, now.Add(wait), now
}

func finish(s *Saga, st Status, now time.Time) {
	s.Status, s.OutstandingID, s.DeadlineAt, s.UpdatedAt = st, uuid.Nil, time.Time{}, now
	s.Data.Spec.Env = nil // may hold secrets, and nothing needs it any more
}
