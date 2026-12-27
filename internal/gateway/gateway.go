// Package gateway serves the public REST API: it authenticates, limits and
// validates requests, then passes them to the other services over gRPC.
package gateway

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/swaggest/swgui/v5emb"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"

	"github.com/frozenlake208/container-management-system/api"
	containerv1 "github.com/frozenlake208/container-management-system/api/gen/cms/container/v1"
	monitorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/monitor/v1"
	orchestratorv1 "github.com/frozenlake208/container-management-system/api/gen/cms/orchestrator/v1"
	userv1 "github.com/frozenlake208/container-management-system/api/gen/cms/user/v1"
	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// Config tunes the gateway.
type Config struct {
	RateLimit float64 // requests per second per API key
	RateBurst int
	AuthTTL   time.Duration // how long a valid key is cached
	Heartbeat time.Duration // between comments on an idle log stream
}

// Backends are the connections to the services behind the gateway.
type Backends struct {
	Users, Orchestrator, Containers, Monitor grpc.ClientConnInterface
}

type server struct {
	cfg        Config
	log        *slog.Logger
	users      userv1.UserServiceClient
	sagas      orchestratorv1.OrchestratorServiceClient
	containers containerv1.ContainerServiceClient
	monitor    monitorv1.MonitorServiceClient
	auth       *authenticator
	limits     *ttlCache[string, *limiter]
}

// New returns the gateway's handler.
func New(cfg Config, b Backends, health *observability.Health, log *slog.Logger, reg prometheus.Registerer) http.Handler {
	return otelhttp.NewHandler(newRouter(cfg, b, health, log, reg), "gateway",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string { return r.Method }))
}

func newRouter(cfg Config, b Backends, health *observability.Health, log *slog.Logger, reg prometheus.Registerer) chi.Router {
	users := userv1.NewUserServiceClient(b.Users)
	s := &server{
		cfg: cfg, log: log, users: users,
		sagas:      orchestratorv1.NewOrchestratorServiceClient(b.Orchestrator),
		containers: containerv1.NewContainerServiceClient(b.Containers),
		monitor:    monitorv1.NewMonitorServiceClient(b.Monitor),
		auth:       newAuthenticator(users, cfg.AuthTTL),
		limits:     newTTLCache[string, *limiter](cacheSize),
	}
	r := chi.NewRouter()
	r.Use(requestID, observe(log, reg), s.recoverPanics)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		s.fail(w, r, apperr.New(apperr.KindNotFound, "ROUTE_NOT_FOUND", "no such route"))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeProblem(w, r, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "this route does not support "+r.Method)
	})
	r.Get("/healthz", health.Livez)
	r.Get("/readyz", health.Readyz)
	r.Get("/openapi.yaml", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(api.OpenAPI)
	})
	r.Handle("/docs*", v5emb.New("Container Management System", "/openapi.yaml", "/docs"))
	serveWeb(r)

	r.Route("/v1", func(r chi.Router) {
		r.Use(s.authenticate, s.rateLimit)
		r.Post("/containers", s.createContainer)
		r.Get("/containers", s.listContainers)
		r.Get("/containers/{id}", s.getContainer)
		r.Delete("/containers/{id}", s.deleteContainer)
		r.Post("/containers/{id}/start", s.startContainer)
		r.Post("/containers/{id}/stop", s.stopContainer)
		r.Post("/containers/{id}/restart", s.restartContainer)
		r.Get("/containers/{id}/stats", s.getStats)
		r.Get("/containers/{id}/logs", s.getLogs)
		r.Get("/containers/{id}/uptime", s.getUptime)
		r.Get("/sagas/{id}", s.getSaga)
		r.Get("/me/quota", s.getMyQuota)
		r.Post("/admin/users", s.createUser)
		r.Get("/admin/users/{id}/quota", s.getUserQuota)
		r.Put("/admin/users/{id}/quota", s.setUserQuota)
		r.Post("/admin/users/{id}/keys", s.createKey)
		r.Delete("/admin/users/{id}/keys/{key_id}", s.revokeKey)
	})
	return r
}
