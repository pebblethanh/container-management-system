package observability

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Check reports whether a dependency is usable.
type Check func(context.Context) error

// Health tracks liveness and readiness.
type Health struct {
	mu       sync.RWMutex
	checks   map[string]Check
	draining atomic.Bool
}

// AddCheck registers a readiness check.
func (h *Health) AddCheck(name string, c Check) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.checks == nil {
		h.checks = map[string]Check{}
	}
	h.checks[name] = c
}

// Drain makes /readyz fail so no new traffic arrives during shutdown.
func (h *Health) Drain() { h.draining.Store(true) }

// Livez answers 200 as long as the process can serve HTTP.
func (h *Health) Livez(w http.ResponseWriter, _ *http.Request) {
	writeStatus(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readyz answers 200 when every dependency check passes.
func (h *Health) Readyz(w http.ResponseWriter, r *http.Request) {
	if h.draining.Load() {
		writeStatus(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	h.mu.RLock()
	defer h.mu.RUnlock()
	out, code := map[string]string{"status": "ready"}, http.StatusOK
	for name, check := range h.checks {
		if check(ctx) != nil {
			// The cause stays out of the response: this endpoint needs no auth.
			out["status"], out[name], code = "not ready", "unavailable", http.StatusServiceUnavailable
		}
	}
	writeStatus(w, code, out)
}

func writeStatus(w http.ResponseWriter, code int, body map[string]string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

// AdminHandler serves /metrics, /healthz and /readyz.
func AdminHandler(reg *prometheus.Registry, h *Health) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", h.Livez)
	mux.HandleFunc("GET /readyz", h.Readyz)
	return mux
}
