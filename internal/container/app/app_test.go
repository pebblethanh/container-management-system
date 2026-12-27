package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

var (
	owner  = uuid.New()
	caller = identity.Caller{UserID: owner, Role: identity.Developer}
)

func spec() contracts.ContainerSpec {
	return contracts.ContainerSpec{Name: "web", Image: "nginx", CPUMillis: 100, MemoryMiB: 64, Ports: []contracts.Port{{Container: 80, Protocol: "tcp"}}}
}

func (f *fixture) send(t *testing.T, saga uuid.UUID, p contracts.Payload) contracts.Payload {
	t.Helper()
	cmd, err := contracts.NewEnvelope(p, f.clock)
	require.NoError(t, err)
	cmd.SagaID = saga
	require.NoError(t, f.HandleCommand(t.Context(), cmd))
	return f.store.replies[len(f.store.replies)-1]
}

// running creates a container through the saga's commands.
func (f *fixture) running(t *testing.T) (id, saga uuid.UUID) {
	t.Helper()
	id, saga = uuid.New(), uuid.New()
	s := spec()
	s.Name = "web-" + id.String()[:8]
	require.Equal(t, contracts.ImagePulled{}, f.send(t, saga, contracts.PullImage{ContainerID: id, OwnerID: owner, Spec: s}))
	require.IsType(t, contracts.ContainerCreated{}, f.send(t, saga, contracts.CreateContainer{ContainerID: id}))
	require.Equal(t, contracts.ContainerStarted{}, f.send(t, saga, contracts.StartContainer{ContainerID: id}))
	return id, saga
}

func (f *fixture) state(id uuid.UUID) domain.State { return f.store.rows[id].State }

func TestCreateCommands_FR_CS_02(t *testing.T) {
	f := newFixture(t)
	id, _ := f.running(t)
	require.Equal(t, domain.Running, f.state(id))
	require.Equal(t, 32768, f.store.rows[id].Spec.Ports[0].Host, "the port Docker picked is stored")
	require.Equal(t, contracts.EventCreated, f.store.events[0].Kind)
}

func TestDuplicateCommand_FR_CS_02(t *testing.T) {
	f := newFixture(t)
	cmd, err := contracts.NewEnvelope(contracts.PullImage{ContainerID: uuid.New(), OwnerID: owner, Spec: spec()}, f.clock)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, f.HandleCommand(t.Context(), cmd))
	}
	require.Len(t, f.store.replies, 3, "the stored reply is re-sent")
	require.Equal(t, []string{"pull"}, f.docker.calls, "Docker is not touched again")
}

func TestCommandFailures_FR_CS_02(t *testing.T) {
	id, saga := uuid.New(), uuid.New()
	seed := func(f *fixture, st domain.State) {
		c := domain.New(id, owner, saga, spec())
		c.State = st
		f.store.rows[id] = c
		f.docker.running[c.Host()] = st == domain.Running
	}
	tests := []struct {
		name  string
		setup func(*fixture)
		cmd   contracts.Payload
		want  contracts.Payload // type of the reply
		code  string
		state domain.State // afterwards; "" when there is no entry
	}{
		{"invalid spec", nil, contracts.PullImage{ContainerID: id, Spec: contracts.ContainerSpec{}}, contracts.ImagePullFailed{}, "VALIDATION", ""},
		{"name taken", func(f *fixture) {
			c := domain.New(uuid.New(), owner, saga, spec())
			f.store.rows[c.ID] = c
		}, contracts.PullImage{ContainerID: id, OwnerID: owner, Spec: spec()}, contracts.ImagePullFailed{}, "NAME_TAKEN", ""},
		{"image missing", func(f *fixture) { f.docker.fail["pull"] = ErrImageNotFound }, contracts.PullImage{ContainerID: id, OwnerID: owner, Spec: spec()}, contracts.ImagePullFailed{}, "IMAGE_NOT_FOUND", domain.Failed},
		{"create refused", func(f *fixture) { seed(f, domain.Pending); f.docker.fail["create"] = ErrDocker }, contracts.CreateContainer{ContainerID: id}, contracts.ContainerCreateFailed{}, "DOCKER_ERROR", domain.Failed},
		{"create unknown", nil, contracts.CreateContainer{ContainerID: id}, contracts.ContainerCreateFailed{}, "CONTAINER_NOT_FOUND", ""},
		{"create in wrong state", func(f *fixture) { seed(f, domain.Failed) }, contracts.CreateContainer{ContainerID: id}, contracts.ContainerCreateFailed{}, "INVALID_STATE", domain.Failed},
		{"start refused", func(f *fixture) { seed(f, domain.Creating); f.docker.fail["start"] = ErrDocker }, contracts.StartContainer{ContainerID: id}, contracts.ContainerStartFailed{}, "DOCKER_ERROR", domain.Failed},
		{"start exits", func(f *fixture) { seed(f, domain.Creating); f.docker.exits = true }, contracts.StartContainer{ContainerID: id}, contracts.ContainerStartFailed{}, "CONTAINER_EXITED", domain.Failed},
		{"start unknown", nil, contracts.StartContainer{ContainerID: id}, contracts.ContainerStartFailed{}, "CONTAINER_NOT_FOUND", ""},
		{"start after undo", func(f *fixture) { seed(f, domain.Failed) }, contracts.StartContainer{ContainerID: id}, contracts.ContainerStartFailed{}, "INVALID_STATE", domain.Failed},
		{"stop refused", func(f *fixture) { seed(f, domain.Running); f.docker.fail["stop"] = ErrDockerDown }, contracts.StopContainer{ContainerID: id}, contracts.ContainerStopFailed{}, "DOCKER_UNAVAILABLE", domain.Running},
		{"remove refused", func(f *fixture) { seed(f, domain.Deleting); f.docker.fail["remove"] = ErrDocker }, contracts.RemoveContainer{ContainerID: id, Force: true, FinalState: "DELETED"}, contracts.ContainerRemoveFailed{}, "DOCKER_ERROR", domain.Deleting},
		{"mark unknown", nil, contracts.MarkDeleting{ContainerID: id}, contracts.MarkDeletingFailed{}, "CONTAINER_NOT_FOUND", ""},
		{"mark while creating", func(f *fixture) { seed(f, domain.Creating) }, contracts.MarkDeleting{ContainerID: id}, contracts.MarkDeletingFailed{}, "INVALID_STATE", domain.Creating},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			if tt.setup != nil {
				tt.setup(f)
			}
			got := f.send(t, saga, tt.cmd)
			require.IsType(t, tt.want, got)
			require.Equal(t, tt.code, got.(contracts.Failed).Reason().Code)
			require.Equal(t, tt.state, f.state(id))
		})
	}
}

func TestUndoCreate_FR_CS_02(t *testing.T) {
	f := newFixture(t)
	id, saga := f.running(t)
	require.Equal(t, contracts.ContainerStopped{}, f.send(t, saga, contracts.StopContainer{ContainerID: id}))
	require.Equal(t, domain.Stopped, f.state(id))
	require.Equal(t, contracts.ContainerRemoved{}, f.send(t, saga, contracts.RemoveContainer{ContainerID: id, Force: true, FinalState: "FAILED"}))
	require.Equal(t, domain.Failed, f.state(id))
	require.Empty(t, f.docker.running)
	ghost := uuid.New()
	require.Equal(t, contracts.ContainerStopped{}, f.send(t, saga, contracts.StopContainer{ContainerID: ghost}))
	require.Equal(t, contracts.ContainerRemoved{}, f.send(t, saga, contracts.RemoveContainer{ContainerID: ghost, FinalState: "FAILED"}))
	require.Equal(t, contracts.StateRestored{}, f.send(t, saga, contracts.RestoreState{ContainerID: ghost}))
}

func TestDelete_FR_CS_02(t *testing.T) {
	f := newFixture(t)
	id, saga := f.running(t)
	del := uuid.New()
	require.Equal(t, contracts.Marked{OwnerID: owner, ReservationSagaID: saga}, f.send(t, del, contracts.MarkDeleting{ContainerID: id}))
	require.Equal(t, contracts.StateRestored{}, f.send(t, del, contracts.RestoreState{ContainerID: id}))
	require.Equal(t, domain.Running, f.state(id))
	f.send(t, del, contracts.MarkDeleting{ContainerID: id})
	require.Equal(t, contracts.ContainerRemoved{}, f.send(t, del, contracts.RemoveContainer{ContainerID: id, FinalState: "DELETED"}))
	require.Equal(t, domain.Deleted, f.state(id))
	require.Equal(t, contracts.EventRemoved, f.store.events[len(f.store.events)-1].Kind)
}

func TestHandleCommand_ErrorsAreRetried(t *testing.T) {
	f := newFixture(t)
	require.ErrorContains(t, f.HandleCommand(t.Context(), contracts.Envelope{Type: "Nope"}), "unknown command")
	cmd, err := contracts.NewEnvelope(contracts.RemoveContainer{ContainerID: uuid.New(), FinalState: "RUNNING"}, f.clock)
	require.NoError(t, err)
	require.ErrorContains(t, f.HandleCommand(t.Context(), cmd), "bad final state")
	f.store.err = errors.New("db down")
	require.ErrorContains(t, f.HandleCommand(t.Context(), cmd), "db down")
}

func TestActions_FR_CS_07(t *testing.T) {
	f := newFixture(t)
	id, _ := f.running(t)
	ctx := t.Context()
	c, err := f.Stop(ctx, caller, id, time.Second)
	require.NoError(t, err)
	require.Equal(t, domain.Stopped, c.State)
	_, err = f.Stats(ctx, caller, id)
	require.ErrorIs(t, err, domain.ErrInvalidTransition)
	c, err = f.Start(ctx, caller, id)
	require.NoError(t, err)
	require.Equal(t, domain.Running, c.State)
	_, err = f.Start(ctx, caller, id)
	require.NoError(t, err, "starting a running container is harmless")
	c, err = f.Restart(ctx, caller, id, time.Second)
	require.NoError(t, err)
	require.Equal(t, domain.Running, c.State)

	stranger := identity.Caller{UserID: uuid.New(), Role: identity.Developer}
	_, err = f.Stop(ctx, stranger, id, 0)
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = f.Get(ctx, stranger, id)
	require.ErrorIs(t, err, domain.ErrNotFound)
	_, err = f.Stop(ctx, caller, id, time.Hour)
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)
	_, err = f.Restart(ctx, caller, id, -time.Second)
	require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind)

	f.docker.fail["stop"] = ErrDockerDown
	_, err = f.Stop(ctx, caller, id, 0)
	require.ErrorIs(t, err, ErrDockerDown)
	require.Equal(t, domain.Running, f.state(id), "a failed action changes nothing")
	clear(f.docker.running)
	_, err = f.Start(ctx, caller, id)
	require.ErrorIs(t, err, domain.ErrGone)
	require.ErrorIs(t, f.Logs(ctx, caller, id, 10, false, nil), domain.ErrGone)
}

func TestListAndLogs(t *testing.T) {
	f := newFixture(t)
	id, _ := f.running(t)
	f.running(t)
	ctx := t.Context()
	page, next, err := f.List(ctx, caller, ListRequest{PageSize: 1, State: "running"})
	require.NoError(t, err)
	require.Len(t, page, 1)
	cur, err := decodeCursor(next)
	require.NoError(t, err)
	require.Equal(t, page[0].ID, cur.ID)
	_, next, err = f.List(ctx, caller, ListRequest{Owner: owner.String(), PageToken: next, PageSize: 1000})
	require.NoError(t, err)
	require.Empty(t, next)
	for _, r := range []ListRequest{{State: "asleep"}, {Owner: "bob"}, {PageToken: "%%"}, {PageToken: "aGk"}} {
		_, _, err = f.List(ctx, caller, r)
		require.Equal(t, apperr.KindInvalid, apperr.From(err).Kind, "%+v", r)
	}
	_, _, err = f.List(ctx, caller, ListRequest{Owner: "all"})
	require.ErrorIs(t, err, ErrForbidden)
	_, _, err = f.List(ctx, identity.Caller{Role: identity.Operator}, ListRequest{Owner: "all"})
	require.NoError(t, err)

	require.ErrorIs(t, f.CheckName(ctx, caller, f.store.rows[id].Spec.Name), domain.ErrNameTaken)
	require.NoError(t, f.CheckName(ctx, caller, "other"))
	var got string
	require.NoError(t, f.Logs(ctx, caller, id, 10, false, func(_, l string) error { got = l; return nil }))
	require.Equal(t, "hello", got)
	require.Error(t, f.Logs(ctx, caller, id, -1, false, nil))
}

func TestDockerEvents_FR_CS_05(t *testing.T) {
	type act func(*fixture, uuid.UUID)
	stop := func(f *fixture, id uuid.UUID) {
		if _, err := f.Stop(context.Background(), caller, id, 0); err != nil {
			panic(err)
		}
	}
	restart := func(f *fixture, id uuid.UUID) {
		if _, err := f.Restart(context.Background(), caller, id, 0); err != nil {
			panic(err)
		}
	}
	tests := []struct {
		name   string
		before act
		event  DockerEvent
		delay  time.Duration
		want   contracts.EventKind // "" for none
	}{
		{"start", nil, DockerEvent{Action: "start"}, 0, contracts.EventStarted},
		{"crash", nil, DockerEvent{Action: "die"}, 0, contracts.EventDied},
		{"user stop", stop, DockerEvent{Action: "die"}, 0, contracts.EventStopped},
		{"user restart", restart, DockerEvent{Action: "die"}, 0, ""},
		{"crash well after a restart", restart, DockerEvent{Action: "die"}, time.Minute, contracts.EventDied},
		{"oom", nil, DockerEvent{Action: "oom"}, 0, contracts.EventOOM},
		{"health", nil, DockerEvent{Action: "health_status", Health: "unhealthy"}, 0, contracts.EventHealthChanged},
		{"irrelevant", nil, DockerEvent{Action: "exec"}, 0, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			id, _ := f.running(t)
			if tt.before != nil {
				tt.before(f, id)
			}
			f.store.events = nil
			tt.event.ContainerID, tt.event.At = id, f.clock.Add(tt.delay)
			require.NoError(t, f.handleDockerEvent(t.Context(), tt.event))
			if tt.want == "" {
				require.Empty(t, f.store.events)
				return
			}
			require.Len(t, f.store.events, 1)
			require.Equal(t, tt.want, f.store.events[0].Kind)
			require.Equal(t, tt.event.Health != "", f.store.rows[id].Health == "unhealthy")
		})
	}
	f := newFixture(t)
	require.NoError(t, f.handleDockerEvent(t.Context(), DockerEvent{ContainerID: uuid.New(), Action: "die"}), "unknown containers are ignored")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, f.WatchDocker(ctx))
}

func TestStats_FR_CS_07(t *testing.T) {
	f := newFixture(t)
	id, _ := f.running(t)
	st, err := f.Stats(t.Context(), caller, id)
	require.NoError(t, err)
	require.Zero(t, st.CPUPercent, "one sample is not enough for a rate")
	f.clock = f.clock.Add(time.Second)
	require.NoError(t, f.SampleAll(t.Context()))
	st, ok := f.LatestStats(id)
	require.True(t, ok)
	require.InDelta(t, 50, st.CPUPercent, 0.001, "500 ms of CPU in 1 s")
	require.Len(t, f.AllStats(), 1)
	_, err = f.Stop(t.Context(), caller, id, 0)
	require.NoError(t, err)
	require.NoError(t, f.SampleAll(t.Context()))
	require.Empty(t, f.AllStats())
	require.Zero(t, cpuPercent(Sample{At: f.clock, CPUNanos: 9}, Sample{At: f.clock.Add(1), CPUNanos: 1}), "counter reset")
}

func TestReconcile_FR_CS_06(t *testing.T) {
	f := newFixture(t)
	ctx := t.Context()
	missing, _ := f.running(t)
	crashed, _ := f.running(t)
	revived, _ := f.running(t)
	_, err := f.Stop(ctx, caller, revived, 0)
	require.NoError(t, err)
	delete(f.docker.running, "cms-"+missing.String())
	f.docker.running["cms-"+crashed.String()] = false
	f.docker.running["cms-"+revived.String()] = true
	f.docker.running["cms-"+uuid.NewString()] = true
	cleaning := domain.New(uuid.New(), owner, uuid.New(), spec()) // its saga is still removing it
	cleaning.State, cleaning.UpdatedAt = domain.Failed, f.clock
	f.store.rows[cleaning.ID] = cleaning
	f.docker.running[cleaning.Host()] = true
	f.docker.calls = nil

	for range 2 {
		require.NoError(t, f.Reconcile(ctx))
	}
	require.Equal(t, fakeMetrics{DriftMissing: 1, DriftNotRunning: 1, DriftRunning: 1, DriftOrphan: 1}, f.drift, "each drift is reported once")
	require.Equal(t, domain.Failed, f.state(missing))
	require.Equal(t, domain.Running, f.state(crashed))
	require.NotContains(t, f.docker.calls, "remove")
	require.NotContains(t, f.docker.calls, "start")
	require.NotContains(t, f.docker.calls, "stop")
	f.docker.fail["list"] = ErrDockerDown
	require.ErrorIs(t, f.Reconcile(ctx), ErrDockerDown)
}
