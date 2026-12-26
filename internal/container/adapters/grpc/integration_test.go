//go:build integration

package grpc_test

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	"github.com/frozenlake208/container-management-system/internal/container/adapters/docker"
	grpcadapter "github.com/frozenlake208/container-management-system/internal/container/adapters/grpc"
	"github.com/frozenlake208/container-management-system/internal/container/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/container/app"
	"github.com/frozenlake208/container-management-system/internal/testutil"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/grpcx"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const image = "nginx:1.27-alpine"

type driftCounter struct {
	mu sync.Mutex
	n  map[string]int
}

func (d *driftCounter) DriftDetected(k string)    { d.mu.Lock(); defer d.mu.Unlock(); d.n[k]++ }
func (*driftCounter) DriftCurrent(map[string]int) {}

type env struct {
	db    *pgxpool.Pool
	svc   *app.Service
	api   containerv1.ContainerServiceClient
	raw   *client.Client
	drift *driftCounter
	owner uuid.UUID
	ctx   context.Context // acts as owner
}

func setup(t *testing.T) *env {
	t.Helper()
	log := testutil.Logger(t)
	e := &env{db: testutil.Database(t, "containers"), drift: &driftCounter{n: map[string]int{}}, owner: uuid.New()}
	eng, err := docker.New("cms-test-workloads", "127.0.0.1")
	require.NoError(t, err)
	require.NoError(t, eng.EnsureNetwork(t.Context()))
	require.NoError(t, eng.EnsureNetwork(t.Context()), "creating the network twice is fine")
	e.svc = app.New(pg.New(e.db), eng, log, app.Config{
		PullTimeout: time.Minute, StopTimeout: time.Second, StatsInterval: time.Second, StatsWorkers: 4,
	}, e.drift)
	e.raw, err = client.New(client.FromEnv)
	require.NoError(t, err)
	testutil.Go(t, e.svc.WatchDocker)

	srv := grpcx.NewServer("test", log, observability.NewRegistry())
	grpcadapter.Register(srv, e.svc)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	testutil.Go(t, func(ctx context.Context) error { return grpcx.ServeListener(ctx, srv, lis) })
	conn, err := grpcx.Dial(lis.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	e.api = containerv1.NewContainerServiceClient(conn)
	e.ctx = identity.With(t.Context(), identity.Caller{UserID: e.owner, Role: identity.Developer})
	return e
}

func spec(name string) contracts.ContainerSpec {
	return contracts.ContainerSpec{
		Name: name, Image: image, CPUMillis: 250, MemoryMiB: 64, Ports: []contracts.Port{{Container: 80}},
		Env: map[string]string{"SECRET": "s3cr3t"}, HealthPath: "/", RestartPolicy: "on-failure",
	}
}

func command(t *testing.T, saga uuid.UUID, step int, p contracts.Payload) contracts.Envelope {
	t.Helper()
	c, err := contracts.NewEnvelope(p, time.Now())
	require.NoError(t, err)
	c.SagaID, c.Step, c.Direction = saga, step, contracts.Forward
	return c
}

// send handles a command and returns the reply queued for it.
func (e *env) send(t *testing.T, cmd contracts.Envelope) contracts.Envelope {
	t.Helper()
	require.NoError(t, e.svc.HandleCommand(t.Context(), cmd))
	var r contracts.Envelope
	require.NoError(t, e.db.QueryRow(t.Context(), `
		SELECT payload FROM outbox WHERE payload->>'causation_id' = $1 ORDER BY created_at DESC LIMIT 1`, cmd.MessageID.String()).Scan(&r))
	return r
}

// create brings a container to RUNNING the way the saga does.
func (e *env) create(t *testing.T, s contracts.ContainerSpec) uuid.UUID {
	t.Helper()
	id, saga := uuid.New(), uuid.New()
	t.Cleanup(func() {
		_, _ = e.raw.ContainerRemove(context.Background(), "cms-"+id.String(), client.ContainerRemoveOptions{Force: true})
	})
	require.Equal(t, "ImagePulled", e.send(t, command(t, saga, 2, contracts.PullImage{ContainerID: id, OwnerID: e.owner, Spec: s})).Type)
	require.Equal(t, "ContainerCreated", e.send(t, command(t, saga, 3, contracts.CreateContainer{ContainerID: id})).Type)
	require.Equal(t, "ContainerStarted", e.send(t, command(t, saga, 4, contracts.StartContainer{ContainerID: id})).Type)
	return id
}

func (e *env) events(t *testing.T, id uuid.UUID) []string {
	t.Helper()
	rows, err := e.db.Query(t.Context(), `SELECT type FROM container_events WHERE container_id = $1 ORDER BY occurred_at, id`, id)
	require.NoError(t, err)
	var out []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		out = append(out, s)
	}
	return out
}

func (e *env) eventually(t *testing.T, id uuid.UUID, want ...string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) { require.Equal(c, want, e.events(t, id)) }, 10*time.Second, 50*time.Millisecond)
}

func TestLifecycle_FR_CS_02_03_05_07_NFR_08(t *testing.T) {
	t.Parallel()
	e := setup(t)
	id := e.create(t, spec("web"))

	// Limits, labels and hardening reached Docker.
	res, err := e.raw.ContainerInspect(t.Context(), "cms-"+id.String(), client.ContainerInspectOptions{})
	require.NoError(t, err)
	in := res.Container
	require.Equal(t, int64(250_000_000), in.HostConfig.NanoCPUs)
	require.Equal(t, int64(64<<20), in.HostConfig.Memory)
	require.False(t, in.HostConfig.Privileged)
	require.Contains(t, in.HostConfig.SecurityOpt, "no-new-privileges")
	require.Equal(t, "on-failure", string(in.HostConfig.RestartPolicy.Name))
	require.Equal(t, e.owner.String(), in.Config.Labels["cms.owner"])
	require.Equal(t, id.String(), in.Config.Labels["cms.container_id"])
	require.NotEmpty(t, in.Config.Labels["cms.saga_id"])
	require.Contains(t, in.Config.Env, "SECRET=s3cr3t")

	got, err := e.api.GetContainer(e.ctx, &containerv1.GetContainerRequest{Id: id.String()})
	require.NoError(t, err)
	require.Equal(t, "RUNNING", got.Container.State)
	require.NotZero(t, got.Container.Ports[0].Host, "the port Docker picked is reported")
	require.Equal(t, []string{"SECRET"}, got.Container.EnvKeys)
	require.NotContains(t, got.String(), "s3cr3t", "env values are never returned")

	stopped, err := e.api.StopContainer(e.ctx, &containerv1.StopContainerRequest{Id: id.String(), TimeoutSeconds: 1})
	require.NoError(t, err)
	require.Equal(t, "STOPPED", stopped.Container.State)
	_, err = e.api.GetStats(e.ctx, &containerv1.GetStatsRequest{Id: id.String()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))

	started, err := e.api.StartContainer(e.ctx, &containerv1.StartContainerRequest{Id: id.String()})
	require.NoError(t, err)
	require.Equal(t, "RUNNING", started.Container.State)
	require.NotZero(t, started.Container.Ports[0].Host)

	_, err = e.api.RestartContainer(e.ctx, &containerv1.RestartContainerRequest{Id: id.String(), TimeoutSeconds: 1})
	require.NoError(t, err)
	// A restart is not a crash: no "died" event.
	e.eventually(t, id, "created", "started", "stopped", "started", "started")

	require.NoError(t, e.svc.SampleAll(t.Context()))
	st, err := e.api.GetStats(e.ctx, &containerv1.GetStatsRequest{Id: id.String()})
	require.NoError(t, err)
	require.NotZero(t, st.Stats.MemoryBytes)
	require.LessOrEqual(t, st.Stats.MemoryBytes, uint64(64<<20))

	del := uuid.New()
	require.Equal(t, "Marked", e.send(t, command(t, del, 1, contracts.MarkDeleting{ContainerID: id})).Type)
	_, err = e.api.StartContainer(e.ctx, &containerv1.StartContainerRequest{Id: id.String()})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "no user action during a delete")
	require.Equal(t, "ContainerRemoved", e.send(t, command(t, del, 2, contracts.RemoveContainer{ContainerID: id, FinalState: "DELETED"})).Type)
	_, err = e.raw.ContainerInspect(t.Context(), "cms-"+id.String(), client.ContainerInspectOptions{})
	require.Error(t, err, "the container is gone from Docker")
	got, err = e.api.GetContainer(e.ctx, &containerv1.GetContainerRequest{Id: id.String()})
	require.NoError(t, err)
	require.Equal(t, "DELETED", got.Container.State)
}

func TestLogs_FR_CS_07(t *testing.T) {
	t.Parallel()
	e := setup(t)
	id := e.create(t, spec("logs"))
	read := func(ctx context.Context, tail int32, follow bool) grpc.ServerStreamingClient[containerv1.StreamLogsResponse] {
		s, err := e.api.StreamLogs(ctx, &containerv1.StreamLogsRequest{Id: id.String(), Tail: tail, Follow: follow})
		require.NoError(t, err)
		return s
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, n := read(e.ctx, 5, false), 0
		for {
			if _, err := s.Recv(); err != nil {
				break
			}
			n++
		}
		require.Equal(c, 5, n)
	}, 10*time.Second, 100*time.Millisecond)

	// Follow keeps the stream open and delivers what comes next.
	ctx, cancel := context.WithCancel(e.ctx)
	s := read(ctx, 0, true)
	time.Sleep(300 * time.Millisecond)
	_, err := e.raw.ContainerKill(t.Context(), "cms-"+id.String(), client.ContainerKillOptions{Signal: "HUP"})
	require.NoError(t, err)
	for { // nginx may still be printing how it started
		m, err := s.Recv() // fails when the test's time is up
		require.NoError(t, err)
		if strings.Contains(m.Line, "SIGHUP") {
			require.Equal(t, "stderr", m.Stream)
			break
		}
	}
	cancel()
	require.Eventually(t, func() bool { _, err := s.Recv(); return status.Code(err) == codes.Canceled }, 5*time.Second, time.Millisecond)
}

func TestOwnership(t *testing.T) {
	t.Parallel()
	e := setup(t)
	id := e.create(t, spec("mine"))
	as := func(role identity.Role) context.Context {
		return identity.With(t.Context(), identity.Caller{UserID: uuid.New(), Role: role})
	}
	stranger, operator := as(identity.Developer), as(identity.Operator)
	_, err := e.api.GetContainer(stranger, &containerv1.GetContainerRequest{Id: id.String()})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = e.api.StopContainer(stranger, &containerv1.StopContainerRequest{Id: id.String()})
	require.Equal(t, codes.NotFound, status.Code(err))
	_, err = e.api.GetContainer(t.Context(), &containerv1.GetContainerRequest{Id: id.String()})
	require.Equal(t, codes.NotFound, status.Code(err), "no identity, no access")
	_, err = e.api.ListContainers(stranger, &containerv1.ListContainersRequest{Owner: "all"})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = e.api.BatchStats(operator, &containerv1.BatchStatsRequest{})
	require.Equal(t, codes.PermissionDenied, status.Code(err))
	list, err := e.api.ListContainers(operator, &containerv1.ListContainersRequest{Owner: "all"})
	require.NoError(t, err)
	require.Len(t, list.Containers, 1)
	list, err = e.api.ListContainers(stranger, &containerv1.ListContainersRequest{})
	require.NoError(t, err)
	require.Empty(t, list.Containers)
}

func TestCommands_FR_CS_02_IdempotentAndSafeToFail(t *testing.T) {
	t.Parallel()
	e := setup(t)
	id, saga := uuid.New(), uuid.New()
	pull := command(t, saga, 2, contracts.PullImage{ContainerID: id, OwnerID: e.owner, Spec: spec("dup")})
	first := e.send(t, pull)
	again := e.send(t, pull)
	require.Equal(t, "ImagePulled", again.Type, "a duplicate gets the stored reply")
	require.NotEqual(t, first.MessageID, again.MessageID)

	create := command(t, saga, 3, contracts.CreateContainer{ContainerID: id})
	t.Cleanup(func() {
		_, _ = e.raw.ContainerRemove(context.Background(), "cms-"+id.String(), client.ContainerRemoveOptions{Force: true})
	})
	r1 := e.send(t, create)
	// The same step under a new message ID, as after a crash between Docker and commit.
	r2 := e.send(t, command(t, saga, 3, contracts.CreateContainer{ContainerID: id}))
	require.JSONEq(t, string(r1.Payload), string(r2.Payload), "no second container")

	t.Run("name taken", func(t *testing.T) {
		r := e.send(t, command(t, uuid.New(), 2, contracts.PullImage{ContainerID: uuid.New(), OwnerID: e.owner, Spec: spec("dup")}))
		f, failed, err := contracts.FailureOf(r)
		require.NoError(t, err)
		require.True(t, failed)
		require.Equal(t, "NAME_TAKEN", f.Code)
	})
	t.Run("undo frees the name", func(t *testing.T) {
		require.Equal(t, "ContainerRemoved", e.send(t, command(t, saga, 3, contracts.RemoveContainer{ContainerID: id, Force: true, FinalState: "FAILED"})).Type)
		require.Equal(t, "ImagePulled", e.send(t, command(t, uuid.New(), 2, contracts.PullImage{ContainerID: uuid.New(), OwnerID: e.owner, Spec: spec("dup")})).Type)
	})
	t.Run("deleting a failed container does not claim its name again", func(t *testing.T) {
		require.Equal(t, "Marked", e.send(t, command(t, uuid.New(), 1, contracts.MarkDeleting{ContainerID: id})).Type)
		require.Equal(t, "ContainerRemoved", e.send(t, command(t, uuid.New(), 2, contracts.RemoveContainer{ContainerID: id, FinalState: "DELETED"})).Type)
	})
	t.Run("undo of something that never happened", func(t *testing.T) {
		ghost := uuid.New()
		require.Equal(t, "ContainerStopped", e.send(t, command(t, saga, 4, contracts.StopContainer{ContainerID: ghost})).Type)
		require.Equal(t, "ContainerRemoved", e.send(t, command(t, saga, 3, contracts.RemoveContainer{ContainerID: ghost, Force: true, FinalState: "FAILED"})).Type)
		require.Equal(t, "StateRestored", e.send(t, command(t, saga, 1, contracts.RestoreState{ContainerID: ghost})).Type)
	})
	t.Run("bad image", func(t *testing.T) {
		s := spec("bad-image")
		s.Image = "nginx:no-such-tag-cms"
		bad := uuid.New()
		f, failed, err := contracts.FailureOf(e.send(t, command(t, uuid.New(), 2, contracts.PullImage{ContainerID: bad, OwnerID: e.owner, Spec: s})))
		require.NoError(t, err)
		require.True(t, failed)
		require.False(t, f.Retryable)
		require.Equal(t, "IMAGE_NOT_FOUND", f.Code, f.Message)
		got, err := e.api.GetContainer(e.ctx, &containerv1.GetContainerRequest{Id: bad.String()})
		require.NoError(t, err)
		require.Equal(t, "FAILED", got.Container.State)
	})
	t.Run("port conflict fails the start", func(t *testing.T) {
		a := e.create(t, spec("port-a"))
		got, err := e.api.GetContainer(e.ctx, &containerv1.GetContainerRequest{Id: a.String()})
		require.NoError(t, err)
		s := spec("port-b")
		s.Ports[0].Host = int(got.Container.Ports[0].Host)
		b, saga := uuid.New(), uuid.New()
		e.send(t, command(t, saga, 2, contracts.PullImage{ContainerID: b, OwnerID: e.owner, Spec: s}))
		e.send(t, command(t, saga, 3, contracts.CreateContainer{ContainerID: b}))
		r := e.send(t, command(t, saga, 4, contracts.StartContainer{ContainerID: b}))
		require.Equal(t, "ContainerStartFailed", r.Type)
		require.Contains(t, strings.ToLower(string(r.Payload)), "port")
		require.Equal(t, "ContainerRemoved", e.send(t, command(t, saga, 3, contracts.RemoveContainer{ContainerID: b, Force: true, FinalState: "FAILED"})).Type)
	})
}

func TestReconciler_FR_CS_06_NFR_07(t *testing.T) {
	t.Parallel()
	e := setup(t)
	missing, crashed, ok := e.create(t, spec("missing")), e.create(t, spec("crashed")), e.create(t, spec("ok"))
	require.NoError(t, e.svc.Reconcile(t.Context()))
	base := e.drift.n["orphan"] // other tests' containers have no row in this test's catalog
	require.Zero(t, e.drift.n["missing"]+e.drift.n["not_running"])

	_, err := e.raw.ContainerRemove(t.Context(), "cms-"+missing.String(), client.ContainerRemoveOptions{Force: true})
	require.NoError(t, err)
	_, err = e.raw.ContainerKill(t.Context(), "cms-"+crashed.String(), client.ContainerKillOptions{})
	require.NoError(t, err)
	e.eventually(t, crashed, "created", "started", "died")
	require.NoError(t, e.svc.Reconcile(t.Context()))
	require.NoError(t, e.svc.Reconcile(t.Context()))
	require.Equal(t, 1, e.drift.n["missing"], "found, and reported once")
	require.Equal(t, 1, e.drift.n["not_running"])
	require.GreaterOrEqual(t, e.drift.n["orphan"], base)
	require.Contains(t, e.events(t, missing), "drift_detected")

	state := func(id uuid.UUID) string {
		got, err := e.api.GetContainer(e.ctx, &containerv1.GetContainerRequest{Id: id.String()})
		require.NoError(t, err)
		return got.Container.State
	}
	require.Equal(t, "FAILED", state(missing))
	require.Equal(t, "RUNNING", state(crashed), "a crash is downtime, not a stop")
	require.Equal(t, "RUNNING", state(ok))
	_, err = e.api.StartContainer(e.ctx, &containerv1.StartContainerRequest{Id: crashed.String()})
	require.NoError(t, err, "a crashed container can be started again")
}

func TestReconciler_FR_CS_06_ReportsOrphanAndLeavesItAlone(t *testing.T) {
	t.Parallel()
	e := setup(t)
	id := e.create(t, spec("orphan"))
	_, err := e.db.Exec(t.Context(), `TRUNCATE containers, container_events`)
	require.NoError(t, err)
	require.NoError(t, e.svc.Reconcile(t.Context()))
	require.NotZero(t, e.drift.n["orphan"])
	res, err := e.raw.ContainerInspect(t.Context(), "cms-"+id.String(), client.ContainerInspectOptions{})
	require.NoError(t, err)
	require.True(t, res.Container.State.Running, "never deleted without a saga")
}

func TestListPagination(t *testing.T) {
	t.Parallel()
	e := setup(t)
	for range 5 {
		e.send(t, command(t, uuid.New(), 2, contracts.PullImage{ContainerID: uuid.New(), OwnerID: e.owner, Spec: spec("p-" + uuid.NewString()[:8])}))
	}
	seen, token := map[string]bool{}, ""
	for page := range 3 {
		r, err := e.api.ListContainers(e.ctx, &containerv1.ListContainersRequest{PageSize: 2, PageToken: token, State: "pending"})
		require.NoError(t, err)
		require.Len(t, r.Containers, []int{2, 2, 1}[page])
		for _, c := range r.Containers {
			require.False(t, seen[c.Id])
			seen[c.Id] = true
		}
		token = r.NextPageToken
	}
	require.Empty(t, token)
	_, err := e.api.ListContainers(e.ctx, &containerv1.ListContainersRequest{PageToken: "junk"})
	require.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = e.api.CheckName(e.ctx, &containerv1.CheckNameRequest{Name: "free"})
	require.NoError(t, err)
}
