package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func logLine(t *testing.T, ctx context.Context, args ...any) (map[string]any, string) {
	t.Helper()
	var buf bytes.Buffer
	NewLogger(&buf, "svc", "info").InfoContext(ctx, "hello", args...)
	var m map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &m))
	return m, buf.String()
}

func TestLogger_FR_GW_03_RequiredFields(t *testing.T) {
	ctx := WithContainerID(WithSagaID(WithRequestID(t.Context(), "r1"), "s1"), "c1")
	m, _ := logLine(t, ctx, "k", "v")
	require.Contains(t, m, "ts")
	require.NotContains(t, m, "time")
	require.Subset(t, m, map[string]any{
		"level": "info", "service": "svc", "msg": "hello", "k": "v",
		"request_id": "r1", "saga_id": "s1", "container_id": "c1",
	})

	m, _ = logLine(t, t.Context())
	require.Contains(t, m, "request_id", "request_id is on every line")
	require.NotContains(t, m, "saga_id")
	require.NotContains(t, m, "trace_id")
}

func TestLogger_NFR_09_MasksSecrets(t *testing.T) {
	_, raw := logLine(t, t.Context(),
		"api_key", "cms_topsecret", "X-API-Key", "cms_topsecret",
		"env", map[string]string{"DB_PASS": "topsecret"}, "body", "topsecret",
		slog.Group("req", "authorization", "topsecret"))
	require.NotContains(t, raw, "topsecret")
	require.Contains(t, raw, redacted)
}

func TestAdminHandler(t *testing.T) {
	h := &Health{}
	srv := AdminHandler(NewRegistry(), h)
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	require.Equal(t, 200, get("/healthz").Code)
	require.Equal(t, 200, get("/readyz").Code)
	require.Contains(t, get("/metrics").Body.String(), "go_goroutines")

	h.AddCheck("postgres", func(context.Context) error { return errors.New("dial 10.0.0.1: refused") })
	w := get("/readyz")
	require.Equal(t, 503, w.Code)
	require.Contains(t, w.Body.String(), "postgres")
	require.NotContains(t, w.Body.String(), "10.0.0.1")
	require.Equal(t, 200, get("/healthz").Code, "liveness ignores dependencies")

	h.Drain()
	require.Contains(t, get("/readyz").Body.String(), "draining")
}
