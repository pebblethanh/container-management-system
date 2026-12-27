package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
	"github.com/getkin/kin-openapi/routers/gorillamux"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/frozenlake208/container-management-system/api"
	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	monitorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/monitor/v1"
	orchestratorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/orchestrator/v1"
	userv1 "github.com/frozenlake208/container-management-system/api/gen/cms/user/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/grpcx"
	"github.com/frozenlake208/container-management-system/pkg/identity"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const goodKey = "cms_abcdefgh_0123456789abcdefghijABCDEFGHIJ01"

var (
	userID      = uuid.NewString()
	containerID = uuid.NewString()
	sagaID      = uuid.NewString()
)

// backend fakes all four services. err, when set, fails every call but Authenticate.
type backend struct {
	userv1.UnimplementedUserServiceServer
	orchestratorv1.UnimplementedOrchestratorServiceServer
	containerv1.UnimplementedContainerServiceServer
	monitorv1.UnimplementedMonitorServiceServer

	mu         sync.Mutex
	err        error
	authErr    error
	auths      int
	state      string
	replays    map[string][]byte
	creates    []*orchestratorv1.StartCreateRequest
	caller     identity.Caller
	requestIDs []string
	logGate    chan struct{}
}

func (b *backend) seen(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.caller = identity.From(ctx)
	b.requestIDs = append(b.requestIDs, observability.RequestID(ctx))
	return b.err
}

func (b *backend) Authenticate(_ context.Context, r *userv1.AuthenticateRequest) (*userv1.AuthenticateResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.auths++
	if b.authErr != nil {
		return nil, b.authErr
	}
	if len(r.KeyHash) != 32 {
		return nil, fmt.Errorf("got %d bytes, not a hash", len(r.KeyHash))
	}
	return &userv1.AuthenticateResponse{UserId: userID, Role: "developer", KeyId: fmt.Sprintf("%x", r.KeyHash[:4])}, nil
}

func (b *backend) container() *containerv1.Container {
	now := timestamppb.Now()
	return &containerv1.Container{
		Id: containerID, OwnerId: userID, Name: "web", Image: "nginx", State: b.state, Health: "none", CpuMillis: 100, MemoryMib: 64,
		Ports: []*containerv1.Port{{Container: 80, Host: 32768, Protocol: "tcp"}}, HealthPath: "/", RestartPolicy: "always", SlaTarget: 99.5,
		CreatedAt: now, UpdatedAt: now,
	}
}

func (b *backend) GetContainer(ctx context.Context, _ *containerv1.GetContainerRequest) (*containerv1.GetContainerResponse, error) {
	return &containerv1.GetContainerResponse{Container: b.container(), Stats: &containerv1.Stats{SampledAt: timestamppb.Now()}}, b.seen(ctx)
}

func (b *backend) ListContainers(ctx context.Context, _ *containerv1.ListContainersRequest) (*containerv1.ListContainersResponse, error) {
	return &containerv1.ListContainersResponse{Containers: []*containerv1.Container{b.container()}, NextPageToken: "next"}, b.seen(ctx)
}

func (b *backend) StartContainer(ctx context.Context, _ *containerv1.StartContainerRequest) (*containerv1.ActionResponse, error) {
	return &containerv1.ActionResponse{Container: b.container()}, b.seen(ctx)
}

func (b *backend) StopContainer(ctx context.Context, r *containerv1.StopContainerRequest) (*containerv1.ActionResponse, error) {
	if r.TimeoutSeconds != 7 {
		return nil, fmt.Errorf("timeout %d", r.TimeoutSeconds)
	}
	return &containerv1.ActionResponse{Container: b.container()}, b.seen(ctx)
}

func (b *backend) RestartContainer(ctx context.Context, _ *containerv1.RestartContainerRequest) (*containerv1.ActionResponse, error) {
	return &containerv1.ActionResponse{Container: b.container()}, b.seen(ctx)
}

func (b *backend) GetStats(ctx context.Context, _ *containerv1.GetStatsRequest) (*containerv1.GetStatsResponse, error) {
	return &containerv1.GetStatsResponse{Stats: &containerv1.Stats{CpuPercent: 1.5, SampledAt: timestamppb.Now()}}, b.seen(ctx)
}

func (b *backend) CheckName(ctx context.Context, _ *containerv1.CheckNameRequest) (*containerv1.CheckNameResponse, error) {
	return &containerv1.CheckNameResponse{}, b.seen(ctx)
}

func (b *backend) StreamLogs(r *containerv1.StreamLogsRequest, s grpc.ServerStreamingServer[containerv1.StreamLogsResponse]) error {
	if err := b.seen(s.Context()); err != nil {
		return err
	}
	_ = s.Send(&containerv1.StreamLogsResponse{Stream: "stdout", Line: "one\r\ntwo"})
	if r.Follow {
		select {
		case <-b.logGate:
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	return s.Send(&containerv1.StreamLogsResponse{Stream: "stderr", Line: "last"})
}

func (b *backend) FindReplay(ctx context.Context, r *orchestratorv1.FindReplayRequest) (*orchestratorv1.FindReplayResponse, error) {
	b.mu.Lock()
	hash, ok := b.replays[r.Idempotency.Key]
	b.mu.Unlock()
	if !ok {
		return &orchestratorv1.FindReplayResponse{}, b.seen(ctx)
	}
	if !bytes.Equal(hash, r.Idempotency.RequestHash) {
		return nil, apperr.New(apperr.KindUnprocessable, "IDEMPOTENCY_KEY_REUSED", "used for another request")
	}
	return &orchestratorv1.FindReplayResponse{Saga: &orchestratorv1.StartSagaResponse{SagaId: sagaID, ContainerId: containerID, Replayed: true}}, nil
}

func (b *backend) StartCreate(ctx context.Context, r *orchestratorv1.StartCreateRequest) (*orchestratorv1.StartSagaResponse, error) {
	b.mu.Lock()
	b.creates = append(b.creates, r)
	if r.Idempotency != nil {
		b.replays[r.Idempotency.Key] = r.Idempotency.RequestHash
	}
	b.mu.Unlock()
	return &orchestratorv1.StartSagaResponse{SagaId: sagaID, ContainerId: containerID}, b.seen(ctx)
}

func (b *backend) StartDelete(ctx context.Context, r *orchestratorv1.StartDeleteRequest) (*orchestratorv1.StartSagaResponse, error) {
	return &orchestratorv1.StartSagaResponse{SagaId: sagaID, ContainerId: r.ContainerId}, b.seen(ctx)
}

func (b *backend) GetSaga(ctx context.Context, r *orchestratorv1.GetSagaRequest) (*orchestratorv1.GetSagaResponse, error) {
	now := timestamppb.Now()
	return &orchestratorv1.GetSagaResponse{Saga: &orchestratorv1.Saga{
		Id: r.Id, Type: "CreateContainer", Status: "RUNNING_STEP", CurrentStep: 2, ContainerId: containerID, UserId: userID, CreatedAt: now, UpdatedAt: now,
		Steps: []*orchestratorv1.SagaStep{
			{Step: 1, Name: "ReserveQuota", Direction: "forward", Status: "SUCCEEDED", Attempt: 1, StartedAt: now, FinishedAt: now},
			{Step: 2, Name: "PullImage", Direction: "forward", Status: "STARTED", Attempt: 1, StartedAt: now},
		},
	}}, b.seen(ctx)
}

func (b *backend) GetUptime(ctx context.Context, r *monitorv1.GetUptimeRequest) (*monitorv1.GetUptimeResponse, error) {
	out := &monitorv1.GetUptimeResponse{Status: "no_data", SlaTarget: 99.5, From: timestamppb.Now(), To: timestamppb.Now()}
	if r.From != nil {
		v := 99.9
		out.UptimePercent, out.Status, out.Samples, out.From = &v, "met", 10, r.From
	}
	return out, b.seen(ctx)
}

func quota() (*userv1.Quota, *userv1.Usage) {
	return &userv1.Quota{MaxContainers: 10, MaxCpuMillis: 4000, MaxMemoryMib: 4096}, &userv1.Usage{Containers: 1}
}

func (b *backend) GetQuota(ctx context.Context, _ *userv1.GetQuotaRequest) (*userv1.GetQuotaResponse, error) {
	q, u := quota()
	return &userv1.GetQuotaResponse{Quota: q, Usage: u}, b.seen(ctx)
}

func (b *backend) SetQuota(ctx context.Context, r *userv1.SetQuotaRequest) (*userv1.SetQuotaResponse, error) {
	return &userv1.SetQuotaResponse{Quota: r.Quota}, b.seen(ctx)
}

func (b *backend) CreateUser(ctx context.Context, r *userv1.CreateUserRequest) (*userv1.CreateUserResponse, error) {
	q, _ := quota()
	return &userv1.CreateUserResponse{
		User: &userv1.User{Id: userID, Email: r.Email, Role: "developer", CreatedAt: timestamppb.Now()}, Quota: q,
		Key: &userv1.APIKey{Id: uuid.NewString(), Prefix: "abcdefgh", Secret: goodKey},
	}, b.seen(ctx)
}

func (b *backend) CreateAPIKey(ctx context.Context, _ *userv1.CreateAPIKeyRequest) (*userv1.CreateAPIKeyResponse, error) {
	return &userv1.CreateAPIKeyResponse{Key: &userv1.APIKey{Id: uuid.NewString(), Prefix: "abcdefgh", Secret: goodKey}}, b.seen(ctx)
}

func (b *backend) RevokeAPIKey(ctx context.Context, _ *userv1.RevokeAPIKeyRequest) (*userv1.RevokeAPIKeyResponse, error) {
	return &userv1.RevokeAPIKeyResponse{}, b.seen(ctx)
}

type fixture struct {
	*backend
	t      *testing.T
	url    string
	logs   *syncBuffer
	router routers.Router
	routes chi.Routes
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func setup(t *testing.T, change func(*Config)) *fixture {
	t.Helper()
	f := &fixture{backend: &backend{state: "RUNNING", replays: map[string][]byte{}, logGate: make(chan struct{})}, t: t, logs: &syncBuffer{}}
	srv := grpcx.NewServer("fake", slog.New(slog.NewTextHandler(io.Discard, nil)), observability.NewRegistry())
	userv1.RegisterUserServiceServer(srv, f.backend)
	orchestratorv1.RegisterOrchestratorServiceServer(srv, f.backend)
	containerv1.RegisterContainerServiceServer(srv, f.backend)
	monitorv1.RegisterMonitorServiceServer(srv, f.backend)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpcx.Dial(lis.Addr().String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	cfg := Config{RateLimit: 1000, RateBurst: 1000, AuthTTL: time.Minute, Heartbeat: time.Minute}
	if change != nil {
		change(&cfg)
	}
	b := Backends{conn, conn, conn, conn}
	log := observability.NewLogger(f.logs, "gateway", "debug")
	h := New(cfg, b, &observability.Health{}, log, observability.NewRegistry())
	f.routes = newRouter(cfg, b, &observability.Health{}, log, observability.NewRegistry())
	web := httptest.NewServer(h)
	t.Cleanup(web.Close)
	f.url = web.URL

	openapi3.DefineStringFormatValidator("uuid", openapi3.NewCallbackValidator(func(s string) error {
		_, err := uuid.Parse(s) // the library's own pattern rejects version 7
		return err
	}))
	doc, err := openapi3.NewLoader().LoadFromData(api.OpenAPI)
	require.NoError(t, err)
	require.NoError(t, doc.Validate(t.Context()))
	f.router, err = gorillamux.NewRouter(doc)
	require.NoError(t, err)
	return f
}

type response struct {
	*http.Response
	body []byte
}

func (r response) problem(t *testing.T) problem {
	t.Helper()
	var p problem
	require.NoError(t, json.Unmarshal(r.body, &p), string(r.body))
	return p
}

// do sends a request and checks the response against openapi.yaml.
func (f *fixture) do(method, path, body string, header ...string) response {
	f.t.Helper()
	req, err := http.NewRequestWithContext(f.t.Context(), method, f.url+path, strings.NewReader(body))
	require.NoError(f.t, err)
	req.Header.Set("X-API-Key", goodKey)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	require.NoError(f.t, err)
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	require.NoError(f.t, err)

	route, params, err := f.router.FindRoute(req)
	if err == nil {
		require.NoError(f.t, openapi3filter.ValidateResponse(f.t.Context(), &openapi3filter.ResponseValidationInput{
			RequestValidationInput: &openapi3filter.RequestValidationInput{Request: req, PathParams: params, Route: route},
			Status:                 res.StatusCode, Header: res.Header, Body: io.NopCloser(bytes.NewReader(b)),
			Options: &openapi3filter.Options{IncludeResponseStatus: true},
		}), "%s %s → %d %s", method, path, res.StatusCode, b)
	}
	return response{res, b}
}

const createBody = `{"name":"web","image":"nginx","cpu_millis":100,"memory_mib":64,"ports":[{"container":80}],"env":{"A":"b"}}`

func TestEveryRouteMatchesTheSpec_FR_GW_01_FR_CS_07(t *testing.T) {
	f := setup(t, nil)
	id, admin := "/v1/containers/"+containerID, "/v1/admin/users/"+userID
	q := `{"max_containers":1,"max_cpu_millis":2,"max_memory_mib":3}`
	calls := []struct {
		method, pattern, path, body string
		status                      int
	}{
		{"POST", "/v1/containers", "/v1/containers", createBody, 202},
		{"GET", "/v1/containers", "/v1/containers?state=RUNNING&page_size=5", "", 200},
		{"GET", "/v1/containers/{id}", id, "", 200},
		{"DELETE", "/v1/containers/{id}", id, "", 202},
		{"POST", "/v1/containers/{id}/start", id + "/start", "", 200},
		{"POST", "/v1/containers/{id}/stop", id + "/stop?timeout=7", "", 200},
		{"POST", "/v1/containers/{id}/restart", id + "/restart", "", 200},
		{"GET", "/v1/containers/{id}/stats", id + "/stats", "", 200},
		{"GET", "/v1/containers/{id}/logs", id + "/logs?tail=5", "", 200},
		{"GET", "/v1/containers/{id}/uptime", id + "/uptime", "", 200},
		{"GET", "/v1/containers/{id}/uptime", id + "/uptime?from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00%2B01:00", "", 200},
		{"GET", "/v1/sagas/{id}", "/v1/sagas/" + sagaID, "", 200},
		{"GET", "/v1/me/quota", "/v1/me/quota", "", 200},
		{"POST", "/v1/admin/users", "/v1/admin/users", `{"email":"a@b.c","quota":` + q + `}`, 201},
		{"GET", "/v1/admin/users/{id}/quota", admin + "/quota", "", 200},
		{"PUT", "/v1/admin/users/{id}/quota", admin + "/quota", q, 200},
		{"POST", "/v1/admin/users/{id}/keys", admin + "/keys", "", 201},
		{"DELETE", "/v1/admin/users/{id}/keys/{key_id}", admin + "/keys/" + uuid.NewString(), "", 204},
		{"GET", "/healthz", "/healthz", "", 200},
		{"GET", "/readyz", "/readyz", "", 200},
	}
	tested := map[string]bool{}
	for _, c := range calls {
		res := f.do(c.method, c.path, c.body)
		require.Equal(t, c.status, res.StatusCode, "%s %s: %s", c.method, c.path, res.body)
		tested[c.method+" "+c.pattern] = true
	}
	// Failures from the backend are documented problems on every route too.
	f.err = apperr.New(apperr.KindConflict, "INVALID_STATE", "not now")
	for _, c := range calls[:len(calls)-2] {
		res := f.do(c.method, c.path, c.body)
		require.Equal(t, 409, res.StatusCode, "%s %s: %s", c.method, c.path, res.body)
		require.Equal(t, "urn:cms:problem:invalid-state", res.problem(t).Type)
	}

	served := map[string]bool{}
	require.NoError(t, chi.Walk(f.routes, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if route != "/" && route != "/openapi.yaml" && !strings.HasPrefix(route, "/docs") && !strings.HasPrefix(route, "/ui/") {
			served[method+" "+route] = true
		}
		return nil
	}))
	doc, err := openapi3.NewLoader().LoadFromData(api.OpenAPI)
	require.NoError(t, err)
	documented := map[string]bool{}
	for path, item := range doc.Paths.Map() {
		for method := range item.Operations() {
			documented[method+" "+path] = true
		}
	}
	require.Equal(t, documented, served, "the spec and the router list the same routes")
	require.Equal(t, documented, tested, "every route is tested")
}

func TestDocs_FR_GW_01(t *testing.T) {
	f := setup(t, nil)
	res := f.do("GET", "/docs", "", "X-API-Key", "")
	require.Equal(t, 200, res.StatusCode)
	require.Contains(t, string(res.body), "/openapi.yaml")
	res = f.do("GET", "/docs/swagger-ui.css", "", "X-API-Key", "")
	require.Equal(t, 200, res.StatusCode, "assets are embedded, not loaded from a CDN")
	res = f.do("GET", "/openapi.yaml", "", "X-API-Key", "")
	require.Equal(t, api.OpenAPI, res.body)
}

func TestAuthentication_FR_GW_02(t *testing.T) {
	f := setup(t, func(c *Config) { c.AuthTTL = 300 * time.Millisecond })
	for _, key := range []string{"", "nope", goodKey + "x"} {
		res := f.do("GET", "/v1/me/quota", "", "X-API-Key", key)
		require.Equal(t, 401, res.StatusCode)
		require.NotEmpty(t, res.Header.Get("WWW-Authenticate"))
	}
	require.Zero(t, f.auths, "malformed keys never reach user-service")

	for range 5 {
		require.Equal(t, 200, f.do("GET", "/v1/me/quota", "").StatusCode)
	}
	require.Equal(t, 1, f.auths, "the answer is cached")
	require.Equal(t, userID, f.caller.UserID.String())
	require.Equal(t, identity.Developer, f.caller.Role)
	time.Sleep(350 * time.Millisecond)
	f.do("GET", "/v1/me/quota", "")
	require.Equal(t, 2, f.auths, "until the TTL ends")

	other := "cms_abcdefgh_" + strings.Repeat("z", 32)
	f.authErr = apperr.New(apperr.KindUnauthenticated, "INVALID_API_KEY", "unknown")
	for range 3 {
		require.Equal(t, 401, f.do("GET", "/v1/me/quota", "", "X-API-Key", other).StatusCode)
	}
	require.Equal(t, 3, f.auths, "refusals are cached too")
	f.authErr = apperr.New(apperr.KindUnavailable, "UNAVAILABLE", "down")
	third := "cms_abcdefgh_" + strings.Repeat("y", 32)
	for range 2 {
		res := f.do("GET", "/v1/me/quota", "", "X-API-Key", third)
		require.Equal(t, 503, res.StatusCode, "an outage is not a bad key")
	}
	require.Equal(t, 5, f.auths, "and is not cached")
}

func TestRequestID_FR_GW_03(t *testing.T) {
	f := setup(t, nil)
	res := f.do("GET", "/v1/me/quota", "")
	id, err := uuid.Parse(res.Header.Get("X-Request-ID"))
	require.NoError(t, err)
	require.Equal(t, uuid.Version(7), id.Version())
	require.Equal(t, id.String(), f.requestIDs[0], "passed on in gRPC metadata")
	mine := uuid.NewString()
	require.Equal(t, mine, f.do("GET", "/v1/me/quota", "", "X-Request-ID", mine).Header.Get("X-Request-ID"))
	res = f.do("GET", "/v1/nope", "", "X-Request-ID", "evil\tvalue")
	require.Equal(t, 404, res.StatusCode)
	require.Equal(t, res.Header.Get("X-Request-ID"), res.problem(t).RequestID)
	require.NotContains(t, res.Header.Get("X-Request-ID"), "evil")
}

func TestWorkflowsAreAsync_FR_GW_04(t *testing.T) {
	f := setup(t, nil)
	res := f.do("POST", "/v1/containers", createBody)
	require.Equal(t, 202, res.StatusCode)
	require.Equal(t, "/v1/sagas/"+sagaID, res.Header.Get("Location"))
	require.JSONEq(t, fmt.Sprintf(`{"container_id":%q,"saga_id":%q}`, containerID, sagaID), string(res.body))
	require.Contains(t, f.logs.String(), `"saga_id":"`+sagaID, "a search by saga_id starts at the gateway")
	require.Equal(t, "unless-stopped", f.creates[0].Spec.RestartPolicy, "defaults are filled in")
	for _, st := range []string{"PENDING", "CREATING", "DELETING", "DELETED"} {
		f.state = st
		require.Equal(t, 409, f.do("DELETE", "/v1/containers/"+containerID, "").StatusCode, st)
	}
}

func TestRateLimit_FR_GW_05(t *testing.T) {
	f := setup(t, func(c *Config) { c.RateLimit, c.RateBurst = 0.5, 3 })
	for range 3 {
		require.Equal(t, 200, f.do("GET", "/v1/me/quota", "").StatusCode)
	}
	res := f.do("GET", "/v1/me/quota", "")
	require.Equal(t, 429, res.StatusCode)
	require.Equal(t, "2", res.Header.Get("Retry-After"))
	other := "cms_abcdefgh_" + strings.Repeat("z", 32)
	require.Equal(t, 200, f.do("GET", "/v1/me/quota", "", "X-API-Key", other).StatusCode, "limits are per key")
	require.Equal(t, 200, f.do("GET", "/healthz", "").StatusCode)
}

func TestIdempotencyKey_FR_GW_06(t *testing.T) {
	f := setup(t, nil)
	first := f.do("POST", "/v1/containers", createBody, "Idempotency-Key", "k1")
	require.Equal(t, 202, first.StatusCode)
	require.Empty(t, first.Header.Get("Idempotent-Replayed"))
	reformatted := strings.ReplaceAll(createBody, ",", " ,\n ")
	again := f.do("POST", "/v1/containers", reformatted, "Idempotency-Key", "k1")
	require.Equal(t, 202, again.StatusCode)
	require.Equal(t, first.body, again.body)
	require.Equal(t, "true", again.Header.Get("Idempotent-Replayed"))
	require.Len(t, f.creates, 1, "no second saga")
	res := f.do("POST", "/v1/containers", strings.Replace(createBody, "web", "web2", 1), "Idempotency-Key", "k1")
	require.Equal(t, 422, res.StatusCode)
	require.Equal(t, 400, f.do("POST", "/v1/containers", createBody, "Idempotency-Key", strings.Repeat("a", 256)).StatusCode)
	require.Equal(t, 422, f.do("DELETE", "/v1/containers/"+containerID, "", "Idempotency-Key", "k1").StatusCode, "a key belongs to one request")
}

func TestBadInput(t *testing.T) {
	f := setup(t, nil)
	id := "/v1/containers/" + containerID
	tests := []struct {
		method, path, body string
		status             int
		detail             string
	}{
		{"POST", "/v1/containers", `{`, 400, "body"},
		{"POST", "/v1/containers", `{"name":"web","privileged":true}`, 400, "unknown field"},
		{"POST", "/v1/containers", createBody + `{}`, 400, "unexpected data"},
		{"POST", "/v1/containers", `{"name":"Web!"}`, 400, "name: "},
		{"POST", "/v1/containers", `{"name":"` + strings.Repeat("a", maxBody) + `"}`, 413, "1 MiB"},
		{"GET", "/v1/containers?page_size=1000", "", 400, "page_size"},
		{"GET", "/v1/containers/not-a-uuid", "", 404, ""},
		{"DELETE", "/v1/containers/not-a-uuid", "", 404, ""},
		{"POST", id + "/stop?timeout=x", "", 400, "timeout"},
		{"GET", id + "/logs?tail=-1", "", 400, "tail"},
		{"GET", id + "/logs?follow=maybe", "", 400, "follow"},
		{"GET", id + "/uptime?from=yesterday", "", 400, "from"},
		{"GET", id + "/uptime?to=tomorrow", "", 400, "to"},
		{"PUT", "/v1/admin/users/" + userID + "/quota", `{"max_containers":1}`, 400, "max_cpu_millis"},
		{"POST", "/v1/admin/users", `{"email":"a@b.c","quota":{}}`, 400, "max_cpu_millis"},
		{"POST", "/v1/admin/users/x/keys", "", 404, ""},
		{"DELETE", "/v1/admin/users/" + userID + "/keys/x", "", 404, ""},
		{"PATCH", id, "", 405, "PATCH"},
	}
	for _, tt := range tests {
		res := f.do(tt.method, tt.path, tt.body)
		require.Equal(t, tt.status, res.StatusCode, "%s %s: %s", tt.method, tt.path, res.body)
		require.Equal(t, "application/problem+json", res.Header.Get("Content-Type"))
		p := res.problem(t)
		require.Equal(t, tt.status, p.Status)
		require.Contains(t, p.Detail, tt.detail)
	}
}

func TestInternalErrorsDoNotLeak_NFR_09(t *testing.T) {
	f := setup(t, nil)
	f.err = fmt.Errorf("pq: password authentication failed for user bob")
	res := f.do("POST", "/v1/containers", createBody)
	require.Equal(t, 500, res.StatusCode)
	require.NotContains(t, string(res.body), "password")
	require.NotContains(t, f.logs.String(), goodKey, "keys are never logged")
	require.NotContains(t, f.logs.String(), `"A"`)
}

func TestFollowLogs_FR_CS_07(t *testing.T) {
	f := setup(t, func(c *Config) { c.Heartbeat = 30 * time.Millisecond })
	req, err := http.NewRequestWithContext(t.Context(), "GET", f.url+"/v1/containers/"+containerID+"/logs?follow=true", nil)
	require.NoError(t, err)
	req.Header.Set("X-API-Key", goodKey)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	require.Equal(t, "text/event-stream", res.Header.Get("Content-Type"))
	sc := bufio.NewScanner(res.Body)
	next := func() string {
		var ev []string
		for sc.Scan() && sc.Text() != "" {
			ev = append(ev, sc.Text())
		}
		return strings.Join(ev, "|")
	}
	require.Equal(t, ": keep-alive", next(), "headers arrive before the first line")
	require.Equal(t, "event: stdout|data: one|data: two", next())
	require.Equal(t, ": keep-alive", next())
	close(f.logGate)
	last := next()
	for last == ": keep-alive" {
		last = next()
	}
	require.Equal(t, "event: stderr|data: last", last)
	require.Equal(t, "event: end|data: ", next())

	f.err = apperr.New(apperr.KindNotFound, "CONTAINER_NOT_FOUND", "no such container")
	require.Equal(t, 404, f.do("GET", "/v1/containers/"+containerID+"/logs?follow=true", "").StatusCode)
}

func TestCacheIsBounded(t *testing.T) {
	c := newTTLCache[int, int](10)
	now := time.Now()
	c.now = func() time.Time { return now }
	for i := range 5 {
		c.set(i, i, time.Second)
	}
	now = now.Add(2 * time.Second)
	for i := 5; i < 100; i++ {
		c.set(i, i, time.Minute)
		require.LessOrEqual(t, len(c.m), 10)
	}
	_, ok := c.get(0)
	require.False(t, ok)
	v, ok := c.get(99)
	require.True(t, ok)
	require.Equal(t, 99, v)
}
