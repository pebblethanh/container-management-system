// Package docker talks to the Docker Engine. It is the only package in the
// repository allowed to import the Docker SDK (FR-CS-01).
package docker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/events"
	"github.com/moby/moby/api/types/network"
	"github.com/moby/moby/client"
	"golang.org/x/sync/errgroup"

	"github.com/frozenlake208/container-management-system/internal/container/app"
	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// Labels CMS puts on every container it creates (FR-CS-03).
const (
	LabelOwner       = "cms.owner"
	LabelContainerID = "cms.container_id"
	LabelSagaID      = "cms.saga_id"
)

const pidsLimit = 512

// Engine implements app.Docker.
type Engine struct {
	cl      *client.Client
	network string
	bindIP  netip.Addr
}

// New connects using the standard DOCKER_* variables, or the local socket.
// Containers join networkName, and their ports are published on bindIP.
func New(networkName, bindIP string) (*Engine, error) {
	cl, err := client.New(client.FromEnv)
	if err != nil {
		return nil, fmt.Errorf("create Docker client: %w", err)
	}
	ip, err := netip.ParseAddr(bindIP)
	if err != nil {
		return nil, fmt.Errorf("parse port bind address: %w", err)
	}
	return &Engine{cl, networkName, ip}, nil
}

// Close releases idle connections.
func (e *Engine) Close() { _ = e.cl.Close() }

// Ping reports whether the Engine answers.
func (e *Engine) Ping(ctx context.Context) error {
	_, err := e.cl.Ping(ctx, client.PingOptions{})
	return translate(ctx, err)
}

// EnsureNetwork creates the workload network when it is missing.
func (e *Engine) EnsureNetwork(ctx context.Context) error {
	_, err := e.cl.NetworkInspect(ctx, e.network, client.NetworkInspectOptions{})
	if errdefs.IsNotFound(err) {
		_, err = e.cl.NetworkCreate(ctx, e.network, client.NetworkCreateOptions{Driver: "bridge"})
		if errdefs.IsConflict(err) {
			err = nil
		}
	}
	return translate(ctx, err)
}

// translate maps SDK errors to the errors the application understands.
func translate(ctx context.Context, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(ctx.Err(), context.Canceled):
		return fmt.Errorf("docker call canceled: %w", ctx.Err())
	case errors.Is(err, context.DeadlineExceeded):
		return app.ErrDocker.WithDetail("Docker did not finish in time")
	case client.IsErrConnectionFailed(err):
		return app.ErrDockerDown
	case errdefs.IsNotFound(err):
		return app.ErrNoContainer
	}
	return app.ErrDocker.WithDetail("%s", shorten(err.Error()))
}

func shorten(s string) string {
	const limit = 300
	s = strings.TrimPrefix(strings.ReplaceAll(s, "\n", " "), "Error response from daemon: ")
	if len(s) > limit {
		s = strings.ToValidUTF8(s[:limit], "") + "…"
	}
	return s
}

// EnsureImage pulls image unless the host already has it.
func (e *Engine) EnsureImage(ctx context.Context, image string) error {
	if _, err := e.cl.ImageInspect(ctx, image); err == nil {
		return nil
	} else if !errdefs.IsNotFound(err) && !errdefs.IsInvalidArgument(err) {
		return translate(ctx, err)
	}
	res, err := e.cl.ImagePull(ctx, image, client.ImagePullOptions{})
	if err == nil {
		err = res.Wait(ctx)
		_ = res.Close()
	}
	switch {
	case err == nil:
		return nil
	case errdefs.IsNotFound(err), errdefs.IsPermissionDenied(err), errdefs.IsUnauthorized(err), errdefs.IsInvalidArgument(err):
		return app.ErrImageNotFound.WithDetail("cannot pull %s: %s", image, shorten(err.Error()))
	}
	return translate(ctx, err)
}

// Create implements app.Docker.
func (e *Engine) Create(ctx context.Context, c domain.Container) (string, error) {
	cfg, host, err := e.config(c)
	if err != nil {
		return "", err
	}
	res, err := e.cl.ContainerCreate(ctx, client.ContainerCreateOptions{
		Name: c.Host(), Config: cfg, HostConfig: host,
		NetworkingConfig: &network.NetworkingConfig{EndpointsConfig: map[string]*network.EndpointSettings{e.network: {}}},
	})
	if errdefs.IsConflict(err) {
		// The name derives from the container ID, so this is an earlier attempt.
		if in, ierr := e.cl.ContainerInspect(ctx, c.Host(), client.ContainerInspectOptions{}); ierr == nil {
			return in.Container.ID, nil
		}
	}
	return res.ID, translate(ctx, err)
}

func (e *Engine) config(c domain.Container) (*container.Config, *container.HostConfig, error) {
	env := make([]string, 0, len(c.Spec.Env))
	for k, v := range c.Spec.Env {
		env = append(env, k+"="+v)
	}
	slices.Sort(env)
	exposed, bindings := network.PortSet{}, network.PortMap{}
	for _, p := range c.Spec.Ports {
		port, err := network.ParsePort(fmt.Sprintf("%d/%s", p.Container, p.Protocol))
		if err != nil {
			return nil, nil, app.ErrDocker.WithDetail("bad port: %v", err)
		}
		hostPort := ""
		if p.Host != 0 {
			hostPort = strconv.Itoa(p.Host)
		}
		exposed[port] = struct{}{}
		bindings[port] = []network.PortBinding{{HostIP: e.bindIP, HostPort: hostPort}}
	}
	pids := int64(pidsLimit)
	return &container.Config{
		Image: c.Spec.Image, Env: env, ExposedPorts: exposed,
		Labels: map[string]string{
			LabelOwner: c.OwnerID.String(), LabelContainerID: c.ID.String(), LabelSagaID: c.CreatedSagaID.String(),
		},
	}, &container.HostConfig{
		NetworkMode:   container.NetworkMode(e.network),
		PortBindings:  bindings,
		RestartPolicy: container.RestartPolicy{Name: container.RestartPolicyMode(c.Spec.RestartPolicy)},
		Privileged:    false,
		SecurityOpt:   []string{"no-new-privileges"},
		// Bounded, so a chatty container cannot fill the host's disk.
		LogConfig: container.LogConfig{Type: "json-file", Config: map[string]string{"max-size": "10m", "max-file": "3"}},
		Resources: container.Resources{
			NanoCPUs:   int64(c.Spec.CPUMillis) * 1_000_000,
			Memory:     int64(c.Spec.MemoryMiB) << 20,
			MemorySwap: int64(c.Spec.MemoryMiB) << 20, // equal to Memory: no swap on top of the limit
			PidsLimit:  &pids,
		},
	}, nil
}

// Start implements app.Docker.
func (e *Engine) Start(ctx context.Context, ref string) error {
	_, err := e.cl.ContainerStart(ctx, ref, client.ContainerStartOptions{})
	return translate(ctx, err)
}

// Stop implements app.Docker.
func (e *Engine) Stop(ctx context.Context, ref string, timeout time.Duration) error {
	secs := int(timeout.Seconds())
	_, err := e.cl.ContainerStop(ctx, ref, client.ContainerStopOptions{Timeout: &secs})
	return translate(ctx, err)
}

// Restart implements app.Docker.
func (e *Engine) Restart(ctx context.Context, ref string, timeout time.Duration) error {
	secs := int(timeout.Seconds())
	_, err := e.cl.ContainerRestart(ctx, ref, client.ContainerRestartOptions{Timeout: &secs})
	return translate(ctx, err)
}

// Remove implements app.Docker.
func (e *Engine) Remove(ctx context.Context, ref string) error {
	_, err := e.cl.ContainerRemove(ctx, ref, client.ContainerRemoveOptions{Force: true, RemoveVolumes: true})
	if errdefs.IsNotFound(err) {
		return nil
	}
	return translate(ctx, err)
}

// Inspect implements app.Docker.
func (e *Engine) Inspect(ctx context.Context, ref string) (app.Runtime, error) {
	res, err := e.cl.ContainerInspect(ctx, ref, client.ContainerInspectOptions{})
	if err != nil {
		return app.Runtime{}, translate(ctx, err)
	}
	in := res.Container
	r := app.Runtime{
		DockerID: in.ID, Running: in.State.Running && !in.State.Restarting, Restarting: in.State.Restarting,
		ExitCode: in.State.ExitCode, Health: domain.HealthNone,
	}
	r.ContainerID, _ = uuid.Parse(in.Config.Labels[LabelContainerID])
	if in.State.Health != nil && in.State.Health.Status != "" {
		r.Health = string(in.State.Health.Status)
	}
	for port := range in.HostConfig.PortBindings {
		p := contracts.Port{Container: int(port.Num()), Protocol: string(port.Proto())}
		if in.NetworkSettings != nil {
			if b := in.NetworkSettings.Ports[port]; len(b) > 0 {
				p.Host, _ = strconv.Atoi(b[0].HostPort)
			}
		}
		r.Ports = append(r.Ports, p)
	}
	slices.SortFunc(r.Ports, func(a, b contracts.Port) int { return a.Container - b.Container })
	return r, nil
}

func managed() client.Filters { return client.Filters{}.Add("label", LabelContainerID) }

// List implements app.Docker.
func (e *Engine) List(ctx context.Context) ([]app.Runtime, error) {
	res, err := e.cl.ContainerList(ctx, client.ContainerListOptions{All: true, Filters: managed()})
	if err != nil {
		return nil, translate(ctx, err)
	}
	out := make([]app.Runtime, 0, len(res.Items))
	for _, c := range res.Items {
		id, err := uuid.Parse(c.Labels[LabelContainerID])
		if err != nil {
			continue
		}
		out = append(out, app.Runtime{
			ContainerID: id, DockerID: c.ID,
			Running: c.State == container.StateRunning, Restarting: c.State == container.StateRestarting,
		})
	}
	return out, nil
}

// Sample implements app.Docker.
func (e *Engine) Sample(ctx context.Context, ref string) (app.Sample, error) {
	res, err := e.cl.ContainerStats(ctx, ref, client.ContainerStatsOptions{})
	if err != nil {
		return app.Sample{}, translate(ctx, err)
	}
	defer func() { _ = res.Body.Close() }()
	var st container.StatsResponse
	if err := json.NewDecoder(res.Body).Decode(&st); err != nil {
		return app.Sample{}, fmt.Errorf("decode stats: %w", err)
	}
	s := app.Sample{At: st.Read, CPUNanos: st.CPUStats.CPUUsage.TotalUsage, MemoryBytes: st.MemoryStats.Usage, MemoryLimit: st.MemoryStats.Limit}
	// Page cache the kernel can drop at any time is not "used" memory. The key
	// is inactive_file on cgroup v2 and total_inactive_file on v1.
	for _, k := range []string{"total_inactive_file", "inactive_file"} {
		if cache, ok := st.MemoryStats.Stats[k]; ok && cache < s.MemoryBytes {
			s.MemoryBytes -= cache
			break
		}
	}
	for _, n := range st.Networks {
		s.NetworkRx += n.RxBytes
		s.NetworkTx += n.TxBytes
	}
	return s, nil
}

// Logs implements app.Docker.
func (e *Engine) Logs(ctx context.Context, ref string, tail int, follow bool, emit func(stream, line string) error) error {
	body, err := e.cl.ContainerLogs(ctx, ref, client.ContainerLogsOptions{
		ShowStdout: true, ShowStderr: true, Follow: follow, Tail: strconv.Itoa(tail),
	})
	if err != nil {
		return translate(ctx, err)
	}
	defer func() { _ = body.Close() }()
	// Docker multiplexes both streams on one connection. Split them, then merge
	// line by line through a channel so emit is never called concurrently.
	type entry struct{ stream, line string }
	lines := make(chan entry)
	outR, outW := io.Pipe()
	errR, errW := io.Pipe()
	var g errgroup.Group
	gctx, cancel := context.WithCancel(ctx)
	defer cancel()
	g.Go(func() error {
		_, err := stdcopy.StdCopy(outW, errW, body)
		_ = outW.CloseWithError(err)
		_ = errW.CloseWithError(err)
		return err
	})
	scan := func(stream string, r *io.PipeReader) func() error {
		return func() error {
			defer func() { _ = r.Close() }() // unblocks StdCopy when we stop early
			br := bufio.NewReaderSize(r, 64<<10)
			for {
				line, err := br.ReadString('\n')
				if line != "" {
					select {
					case lines <- entry{stream, strings.TrimRight(line, "\r\n")}:
					case <-gctx.Done():
						return gctx.Err()
					}
				}
				if err != nil {
					return nil
				}
			}
		}
	}
	g.Go(scan("stdout", outR))
	g.Go(scan("stderr", errR))
	done := make(chan error, 1)
	go func() { done <- g.Wait(); close(lines) }()
	var emitErr error
	for l := range lines {
		if emitErr == nil {
			if emitErr = emit(l.stream, l.line); emitErr != nil {
				cancel()
				_ = body.Close()
			}
		}
	}
	if emitErr != nil {
		return emitErr
	}
	if err := <-done; err != nil && ctx.Err() == nil {
		return fmt.Errorf("read logs: %w", err)
	}
	return nil
}

// Events implements app.Docker.
func (e *Engine) Events(ctx context.Context, since time.Time, handle func(context.Context, app.DockerEvent) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	res := e.cl.Events(ctx, client.EventsListOptions{
		Since: fmt.Sprintf("%d.%09d", since.Unix(), since.Nanosecond()),
		Filters: managed().Add("type", string(events.ContainerEventType)).
			Add("event", "start", "die", "oom", "health_status"),
	})
	for {
		select {
		case err := <-res.Err:
			return fmt.Errorf("docker events: %w", err)
		case m := <-res.Messages:
			if ev, ok := convertEvent(m); ok {
				if err := handle(ctx, ev); err != nil {
					return fmt.Errorf("handle docker event: %w", err)
				}
			}
		}
	}
}

func convertEvent(m events.Message) (app.DockerEvent, bool) {
	id, err := uuid.Parse(m.Actor.Attributes[LabelContainerID])
	if err != nil {
		return app.DockerEvent{}, false
	}
	action, status, _ := strings.Cut(string(m.Action), ": ")
	ev := app.DockerEvent{ContainerID: id, Action: action, Health: status, At: time.Unix(0, m.TimeNano)}
	if code, err := strconv.Atoi(m.Actor.Attributes["exitCode"]); err == nil {
		ev.ExitCode = &code
	}
	return ev, true
}
