package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	monitorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/monitor/v1"
	orchestratorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/orchestrator/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const (
	rpcTimeout         = 10 * time.Second
	defaultStopSeconds = 10
	maxStopSeconds     = 300
	defaultTail        = 200
)

type containerJSON struct {
	ID            string           `json:"id"`
	OwnerID       string           `json:"owner_id"`
	Name          string           `json:"name"`
	Image         string           `json:"image"`
	State         string           `json:"state"`
	Health        string           `json:"health"`
	CPUMillis     int32            `json:"cpu_millis"`
	MemoryMiB     int32            `json:"memory_mib"`
	Ports         []contracts.Port `json:"ports"`
	EnvKeys       []string         `json:"env_keys"`
	HealthPath    string           `json:"health_path"`
	RestartPolicy string           `json:"restart_policy"`
	SLATarget     float64          `json:"sla_target"`
	CreatedAt     time.Time        `json:"created_at"`
	UpdatedAt     time.Time        `json:"updated_at"`
}

func toContainer(c *containerv1.Container) containerJSON {
	out := containerJSON{
		ID: c.GetId(), OwnerID: c.GetOwnerId(), Name: c.GetName(), Image: c.GetImage(), State: c.GetState(), Health: c.GetHealth(),
		CPUMillis: c.GetCpuMillis(), MemoryMiB: c.GetMemoryMib(), Ports: []contracts.Port{}, EnvKeys: c.GetEnvKeys(),
		HealthPath: c.GetHealthPath(), RestartPolicy: c.GetRestartPolicy(), SLATarget: c.GetSlaTarget(),
		CreatedAt: c.GetCreatedAt().AsTime(), UpdatedAt: c.GetUpdatedAt().AsTime(),
	}
	if out.EnvKeys == nil {
		out.EnvKeys = []string{}
	}
	for _, p := range c.GetPorts() {
		out.Ports = append(out.Ports, contracts.Port{Container: int(p.Container), Host: int(p.Host), Protocol: p.Protocol})
	}
	return out
}

type statsJSON struct {
	CPUPercent       float64   `json:"cpu_percent"`
	MemoryBytes      uint64    `json:"memory_bytes"`
	MemoryLimitBytes uint64    `json:"memory_limit_bytes"`
	NetworkRxBytes   uint64    `json:"network_rx_bytes"`
	NetworkTxBytes   uint64    `json:"network_tx_bytes"`
	SampledAt        time.Time `json:"sampled_at"`
}

func toStats(s *containerv1.Stats) *statsJSON {
	if s == nil {
		return nil
	}
	return &statsJSON{s.CpuPercent, s.MemoryBytes, s.MemoryLimitBytes, s.NetworkRxBytes, s.NetworkTxBytes, s.SampledAt.AsTime()}
}

// pathID returns the UUID in the named path parameter. A malformed one cannot
// name anything, so it is a 404 like any other unknown ID.
func pathID(r *http.Request, name string) (string, error) {
	id, err := uuid.Parse(chi.URLParam(r, name))
	if err != nil {
		return "", apperr.New(apperr.KindNotFound, "NOT_FOUND", "no such resource")
	}
	return id.String(), nil
}

func queryInt(r *http.Request, name string, def, lowest, highest int) (int, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return def, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < lowest || n > highest {
		return 0, apperr.Invalid(name, "must be a number from %d to %d", lowest, highest)
	}
	return n, nil
}

type sagaStartedJSON struct {
	ContainerID string `json:"container_id"`
	SagaID      string `json:"saga_id"`
}

// accepted answers a request that started a workflow (FR-GW-04).
func (s *server) accepted(ctx context.Context, w http.ResponseWriter, res *orchestratorv1.StartSagaResponse) {
	ctx = observability.WithContainerID(observability.WithSagaID(ctx, res.SagaId), res.ContainerId)
	s.log.InfoContext(ctx, "workflow accepted", "replayed", res.Replayed)
	w.Header().Set("Location", "/v1/sagas/"+res.SagaId)
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, http.StatusAccepted, sagaStartedJSON{res.ContainerId, res.SagaId})
}

var idempotencyKeyRE = regexp.MustCompile(`^[\x21-\x7e]{1,255}$`)

// idempotency reads the Idempotency-Key header (FR-GW-06). The hash covers the
// normalised request, so formatting differences still count as a repeat.
func idempotency(r *http.Request, body any) (*orchestratorv1.Idempotency, error) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		return nil, nil //nolint:nilnil // no key is a valid answer
	}
	if !idempotencyKeyRE.MatchString(key) {
		return nil, apperr.Invalid("Idempotency-Key", "must be 1-255 printable characters without spaces")
	}
	b, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("hash request: %w", err)
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s %s\n%s", r.Method, r.URL.Path, b)
	return &orchestratorv1.Idempotency{Key: key, RequestHash: h.Sum(nil)}, nil
}

// replay answers a repeated request with the saga the first one started.
// Checks that look at current state must come after it: a retried create would
// otherwise fail because its own container took the name.
func (s *server) replay(ctx context.Context, w http.ResponseWriter, idem *orchestratorv1.Idempotency) (bool, error) {
	if idem == nil {
		return false, nil
	}
	res, err := s.sagas.FindReplay(ctx, &orchestratorv1.FindReplayRequest{Idempotency: idem})
	if err != nil || res.Saga == nil {
		return false, err
	}
	s.accepted(ctx, w, res.Saga)
	return true, nil
}

func (s *server) createContainer(w http.ResponseWriter, r *http.Request) {
	var in contracts.ContainerSpec
	if !s.readJSON(w, r, &in) {
		return
	}
	spec, err := in.Normalize()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	idem, err := idempotency(r, spec)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	if done, err := s.replay(ctx, w, idem); err != nil || done {
		if err != nil {
			s.fail(w, r, err)
		}
		return
	}
	// The saga checks the name again; this only turns the common mistake into an
	// immediate 409.
	if _, err := s.containers.CheckName(ctx, &containerv1.CheckNameRequest{Name: spec.Name}); err != nil {
		s.fail(w, r, err)
		return
	}
	res, err := s.sagas.StartCreate(ctx, &orchestratorv1.StartCreateRequest{Spec: specToProto(spec), Idempotency: idem})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.accepted(ctx, w, res)
}

func specToProto(s contracts.ContainerSpec) *orchestratorv1.ContainerSpec {
	out := &orchestratorv1.ContainerSpec{
		Name: s.Name, Image: s.Image, CpuMillis: int32(s.CPUMillis), MemoryMib: int32(s.MemoryMiB), //nolint:gosec // bounded by Normalize
		Env: s.Env, HealthPath: s.HealthPath, RestartPolicy: s.RestartPolicy, SlaTarget: s.SLATarget,
	}
	for _, p := range s.Ports {
		out.Ports = append(out.Ports, &orchestratorv1.Port{Container: int32(p.Container), Host: int32(p.Host), Protocol: p.Protocol}) //nolint:gosec // bounded by Normalize
	}
	return out
}

var deletable = []string{"RUNNING", "STOPPED", "FAILED"}

func (s *server) deleteContainer(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	idem, err := idempotency(r, nil)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	if done, err := s.replay(ctx, w, idem); err != nil || done {
		if err != nil {
			s.fail(w, r, err)
		}
		return
	}
	// Access is decided here; the state is checked again by the saga's first step.
	c, err := s.containers.GetContainer(ctx, &containerv1.GetContainerRequest{Id: id})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if st := c.GetContainer().GetState(); !slices.Contains(deletable, st) {
		s.fail(w, r, apperr.New(apperr.KindConflict, "INVALID_STATE", "a container that is "+st+" cannot be deleted"))
		return
	}
	res, err := s.sagas.StartDelete(ctx, &orchestratorv1.StartDeleteRequest{ContainerId: id, Idempotency: idem})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.accepted(ctx, w, res)
}

func (s *server) listContainers(w http.ResponseWriter, r *http.Request) {
	size, err := queryInt(r, "page_size", 50, 1, 200)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout)
	defer cancel()
	q := r.URL.Query()
	res, err := s.containers.ListContainers(ctx, &containerv1.ListContainersRequest{
		Owner: q.Get("owner"), State: q.Get("state"), PageSize: int32(size), PageToken: q.Get("page_token"), //nolint:gosec // at most 200
	})
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := struct {
		Containers    []containerJSON `json:"containers"`
		NextPageToken string          `json:"next_page_token"`
	}{Containers: []containerJSON{}, NextPageToken: res.NextPageToken}
	for _, c := range res.Containers {
		out.Containers = append(out.Containers, toContainer(c))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) getContainer(w http.ResponseWriter, r *http.Request) {
	s.withID(w, r, 0, func(ctx context.Context, id string) (any, error) {
		res, err := s.containers.GetContainer(ctx, &containerv1.GetContainerRequest{Id: id})
		if err != nil {
			return nil, err
		}
		return struct {
			containerJSON
			Stats *statsJSON `json:"stats"`
		}{toContainer(res.Container), toStats(res.Stats)}, nil
	})
}

// withID runs a synchronous request about the container (or other resource) in
// the path and answers 200 with what fn returns.
func (s *server) withID(w http.ResponseWriter, r *http.Request, extra time.Duration, fn func(ctx context.Context, id string) (any, error)) {
	id, err := pathID(r, "id")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), rpcTimeout+extra)
	defer cancel()
	out, err := fn(ctx, id)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *server) startContainer(w http.ResponseWriter, r *http.Request) {
	s.withID(w, r, rpcTimeout, func(ctx context.Context, id string) (any, error) {
		res, err := s.containers.StartContainer(ctx, &containerv1.StartContainerRequest{Id: id})
		return toContainer(res.GetContainer()), err
	})
}

func (s *server) stopContainer(w http.ResponseWriter, r *http.Request) {
	s.withStopTimeout(w, r, func(ctx context.Context, id string, seconds int32) (*containerv1.ActionResponse, error) {
		return s.containers.StopContainer(ctx, &containerv1.StopContainerRequest{Id: id, TimeoutSeconds: seconds})
	})
}

func (s *server) restartContainer(w http.ResponseWriter, r *http.Request) {
	s.withStopTimeout(w, r, func(ctx context.Context, id string, seconds int32) (*containerv1.ActionResponse, error) {
		return s.containers.RestartContainer(ctx, &containerv1.RestartContainerRequest{Id: id, TimeoutSeconds: seconds})
	})
}

func (s *server) withStopTimeout(w http.ResponseWriter, r *http.Request, act func(context.Context, string, int32) (*containerv1.ActionResponse, error)) {
	seconds, err := queryInt(r, "timeout", defaultStopSeconds, 0, maxStopSeconds)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.withID(w, r, time.Duration(seconds)*time.Second+rpcTimeout, func(ctx context.Context, id string) (any, error) {
		res, err := act(ctx, id, int32(seconds)) //nolint:gosec // at most maxStopSeconds
		return toContainer(res.GetContainer()), err
	})
}

func (s *server) getStats(w http.ResponseWriter, r *http.Request) {
	s.withID(w, r, 0, func(ctx context.Context, id string) (any, error) {
		res, err := s.containers.GetStats(ctx, &containerv1.GetStatsRequest{Id: id})
		return toStats(res.GetStats()), err
	})
}

func queryTime(r *http.Request, name string) (*timestamppb.Timestamp, error) {
	s := r.URL.Query().Get(name)
	if s == "" {
		return nil, nil //nolint:nilnil // absent is a valid answer
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil, apperr.Invalid(name, "must be an RFC 3339 time such as 2026-12-09T14:00:00Z")
	}
	return timestamppb.New(t), nil
}

func (s *server) getUptime(w http.ResponseWriter, r *http.Request) {
	from, err := queryTime(r, "from")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	to, err := queryTime(r, "to")
	if err != nil {
		s.fail(w, r, err)
		return
	}
	s.withID(w, r, 0, func(ctx context.Context, id string) (any, error) {
		u, err := s.monitor.GetUptime(ctx, &monitorv1.GetUptimeRequest{ContainerId: id, From: from, To: to})
		if err != nil {
			return nil, err
		}
		return struct {
			UptimePercent      *float64  `json:"uptime_percent"`
			DowntimeMinutes    float64   `json:"downtime_minutes"`
			SLATarget          float64   `json:"sla_target"`
			Status             string    `json:"status"`
			ErrorBudgetMinutes float64   `json:"error_budget_minutes"`
			Samples            int64     `json:"samples"`
			ExcludedSamples    int64     `json:"excluded_samples"`
			From               time.Time `json:"from"`
			To                 time.Time `json:"to"`
		}{u.UptimePercent, u.DowntimeMinutes, u.SlaTarget, u.Status, u.ErrorBudgetMinutes, u.Samples, u.ExcludedSamples, u.From.AsTime(), u.To.AsTime()}, nil
	})
}
