package domain

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

var fail = contracts.Failure{Code: "BOOM", Message: "it broke"}

// run drives a saga against a script and records the commands it sends.
type run struct {
	t      *testing.T
	e      Engine
	s      Saga
	now    time.Time
	out    *Outgoing
	sent   []string
	result *Result
}

func start(t *testing.T, typ Type) *run {
	t.Helper()
	spec := contracts.ContainerSpec{Name: "web", Image: "nginx", CPUMillis: 100, MemoryMiB: 64, Env: map[string]string{"A": "secret"}}
	r := &run{t: t, e: NewEngine(Timeouts{Step: 30 * time.Second, Pull: 300 * time.Second}), now: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)}
	r.s = New(typ, uuid.New(), uuid.New(), uuid.New(), Data{Spec: spec}, "req")
	tr, err := r.e.Start(&r.s, r.now)
	require.NoError(t, err)
	r.apply(tr)
	return r
}

func (r *run) apply(t Transition) {
	r.out, r.result = t.Send, t.Result
	if t.Send != nil {
		r.sent = append(r.sent, t.Send.Envelope.Type)
		require.Equal(r.t, r.s.OutstandingID, t.Send.Envelope.MessageID)
	}
}

func (r *run) reply(p contracts.Payload) *run {
	r.t.Helper()
	require.NotNil(r.t, r.out, "nothing is outstanding")
	env, err := r.out.Envelope.Reply(p, r.now)
	require.NoError(r.t, err)
	tr, ok, err := r.e.OnReply(&r.s, env, r.now)
	require.NoError(r.t, err)
	require.True(r.t, ok)
	r.apply(tr)
	return r
}

// expire moves time to the deadline.
func (r *run) expire() *run {
	r.t.Helper()
	r.now = r.s.DeadlineAt
	tr, ok, err := r.e.OnDeadline(&r.s, r.now)
	require.NoError(r.t, err)
	require.True(r.t, ok)
	r.apply(tr)
	return r
}

var createReplies = []contracts.Payload{contracts.QuotaReserved{}, contracts.ImagePulled{}, contracts.ContainerCreated{}, contracts.ContainerStarted{}}

func TestCreateHappyPath_FR_OR_01(t *testing.T) {
	r := start(t, CreateContainer)
	require.Equal(t, RunningStep, r.s.Status)
	for i, p := range createReplies {
		require.Equal(t, i+1, r.s.Step)
		require.Equal(t, contracts.Forward, r.out.Envelope.Direction)
		r.reply(p)
		require.Equal(t, StepSucceeded, r.result.Status)
	}
	require.Equal(t, []string{"ReserveQuota", "PullImage", "CreateContainer", "StartContainer"}, r.sent)
	require.Equal(t, Completed, r.s.Status)
	require.True(t, r.s.DeadlineAt.IsZero())
	require.Nil(t, r.s.Data.Spec.Env, "env values are dropped once the saga ends")
	require.Empty(t, r.s.Error)
}

// Failing at step n must undo steps n-1 … 1; timing out must undo step n too.
func TestCreateFailures_FR_OR_01_FR_OR_03(t *testing.T) {
	undone := map[string]contracts.Payload{
		"ReleaseQuota": contracts.QuotaReleased{}, "RemoveContainer": contracts.ContainerRemoved{}, "StopContainer": contracts.ContainerStopped{},
	}
	tests := []struct {
		name    string
		step    int
		failure contracts.Payload // nil for a timeout
		undo    string
	}{
		{"quota rejected", 1, contracts.QuotaRejected{Failure: fail}, ""},
		{"pull failed", 2, contracts.ImagePullFailed{Failure: fail}, "ReleaseQuota"},
		{"create failed", 3, contracts.ContainerCreateFailed{Failure: fail}, "ReleaseQuota"},
		{"start failed", 4, contracts.ContainerStartFailed{Failure: fail}, "RemoveContainer ReleaseQuota"},
		{"quota timed out", 1, nil, "ReleaseQuota"},
		{"pull timed out", 2, nil, "RemoveContainer ReleaseQuota"},
		{"create timed out", 3, nil, "RemoveContainer ReleaseQuota"},
		{"start timed out", 4, nil, "StopContainer RemoveContainer ReleaseQuota"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := start(t, CreateContainer)
			for i := range tt.step - 1 {
				r.reply(createReplies[i])
			}
			forward := len(r.sent)
			if tt.failure != nil {
				r.reply(tt.failure)
				require.Equal(t, StepFailed, r.result.Status)
				require.Equal(t, "BOOM: it broke", r.s.Error)
			} else {
				began := r.now
				r.expire()
				require.Equal(t, StepTimedOut, r.result.Status)
				want := 30 * time.Second
				if tt.step == 2 {
					want = 300 * time.Second
				}
				require.Equal(t, want, r.now.Sub(began))
				require.Contains(t, r.s.Error, "STEP_TIMEOUT")
			}
			reason := r.s.Error
			for r.s.Status == Compensating {
				require.Equal(t, contracts.Compensate, r.out.Envelope.Direction)
				r.reply(undone[r.out.Envelope.Type])
			}
			require.Equal(t, Compensated, r.s.Status)
			require.Equal(t, tt.undo, strings.Join(r.sent[forward:], " "))
			require.Equal(t, reason, r.s.Error)
		})
	}
}

func TestCompensationRetries_FR_OR_04(t *testing.T) {
	r := start(t, CreateContainer).reply(contracts.QuotaReserved{}).reply(contracts.ImagePullFailed{Failure: fail})
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60, 60}
	for i, w := range want {
		require.Equal(t, i+1, r.s.Attempt)
		require.Equal(t, i+1, r.out.Attempt)
		if i%2 == 0 {
			r.reply(contracts.ContainerRemoveFailed{Failure: fail})
		} else {
			r.expire()
		}
		require.Equal(t, uuid.Nil, r.s.OutstandingID)
		require.Equal(t, w*time.Second, r.s.DeadlineAt.Sub(r.now))
		r.expire()
	}
	require.Equal(t, MaxAttempts, r.s.Attempt)
	require.Equal(t, Compensating, r.s.Status)
	r.expire()
	require.Equal(t, NeedsAttention, r.s.Status)
	require.Contains(t, r.s.Error, "BOOM")
	require.Contains(t, r.s.Error, "undoing step 1 failed")

	r = start(t, CreateContainer).reply(contracts.QuotaReserved{}).reply(contracts.ImagePullFailed{Failure: fail})
	r.expire().expire().reply(contracts.QuotaReleased{})
	require.Equal(t, Compensated, r.s.Status, "a retry that works ends the saga normally")
}

func TestDelete_FR_OR_01(t *testing.T) {
	owner, reservation := uuid.New(), uuid.New()
	marked := contracts.Marked{OwnerID: owner, ReservationSagaID: reservation}

	r := start(t, DeleteContainer).reply(marked).reply(contracts.ContainerRemoved{})
	release, err := contracts.Decode[contracts.ReleaseQuota](r.out.Envelope)
	require.NoError(t, err)
	require.Equal(t, contracts.ReleaseQuota{UserID: owner, ReservationSagaID: reservation}, release, "the owner's quota, not the caller's")
	require.Equal(t, owner.String(), r.out.Key)
	r.reply(contracts.QuotaReleased{})
	require.Equal(t, Completed, r.s.Status)

	r = start(t, DeleteContainer).reply(contracts.MarkDeletingFailed{Failure: fail})
	require.Equal(t, Compensated, r.s.Status, "nothing to undo")
	require.Equal(t, []string{"MarkDeleting"}, r.sent)

	r = start(t, DeleteContainer).expire()
	require.Equal(t, "RestoreState", r.out.Envelope.Type)
	require.Equal(t, Compensated, r.reply(contracts.StateRestored{}).s.Status)
}

func TestDeleteIsRetried_FR_OR_01(t *testing.T) {
	retryable := contracts.Failure{Code: "DOCKER_UNAVAILABLE", Retryable: true}
	r := start(t, DeleteContainer).reply(contracts.Marked{OwnerID: uuid.New(), ReservationSagaID: uuid.New()})
	for i := range 3 * MaxAttempts {
		if i%2 == 0 {
			r.expire() // times out …
		} else {
			r.reply(contracts.ContainerRemoveFailed{Failure: retryable})
		}
		r.expire() // … and is sent again
		require.Equal(t, RunningStep, r.s.Status)
		require.Equal(t, "RemoveContainer", r.out.Envelope.Type)
	}
	r.reply(contracts.ContainerRemoved{})
	for range 3 * MaxAttempts {
		r.expire().expire()
		require.Equal(t, "ReleaseQuota", r.out.Envelope.Type, "past the point of no return")
	}
	require.Equal(t, Completed, r.reply(contracts.QuotaReleased{}).s.Status)

	// Docker refuses for good: put the container back as it was.
	r = start(t, DeleteContainer).reply(contracts.Marked{})
	for range MaxAttempts - 1 {
		r.reply(contracts.ContainerRemoveFailed{Failure: fail}).expire()
	}
	r.reply(contracts.ContainerRemoveFailed{Failure: fail})
	require.Equal(t, "RestoreState", r.out.Envelope.Type)
	require.Equal(t, Compensated, r.reply(contracts.StateRestored{}).s.Status)
}

func TestStaleInputIsIgnored(t *testing.T) {
	r := start(t, CreateContainer)
	first := *r.out
	r.reply(contracts.QuotaReserved{})
	before := r.s
	check := func(ok bool, err error) {
		t.Helper()
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, before, r.s)
	}
	late, err := first.Envelope.Reply(contracts.QuotaReserved{}, r.now)
	require.NoError(t, err)
	_, ok, err := r.e.OnReply(&r.s, late, r.now)
	check(ok, err)
	_, ok, err = r.e.OnDeadline(&r.s, r.now)
	check(ok, err)

	r.reply(contracts.ImagePulled{}).reply(contracts.ContainerCreated{})
	last := *r.out
	r.reply(contracts.ContainerStarted{})
	before = r.s
	late, err = last.Envelope.Reply(contracts.ContainerStartFailed{Failure: fail}, r.now)
	require.NoError(t, err)
	_, ok, err = r.e.OnReply(&r.s, late, r.now)
	check(ok, err)
	_, ok, err = r.e.OnDeadline(&r.s, r.now.Add(time.Hour))
	check(ok, err)
}

func TestUnexpectedReplyIsAnError(t *testing.T) {
	r := start(t, CreateContainer)
	env, err := r.out.Envelope.Reply(contracts.ImagePulled{}, r.now)
	require.NoError(t, err)
	_, _, err = r.e.OnReply(&r.s, env, r.now)
	require.ErrorContains(t, err, "unexpected reply ImagePulled")
	r = start(t, DeleteContainer)
	env, err = r.out.Envelope.Reply(contracts.Marked{}, r.now)
	require.NoError(t, err)
	env.Payload = []byte(`{"owner_id": 5}`)
	_, _, err = r.e.OnReply(&r.s, env, r.now)
	require.Error(t, err)
	env.Type, env.Payload = "MarkDeletingFailed", []byte(`[]`)
	_, _, err = r.e.OnReply(&r.s, env, r.now)
	require.Error(t, err)
}
