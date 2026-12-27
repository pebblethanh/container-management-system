package httpprobe

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestProbe_FR_MS_01(t *testing.T) {
	mux := http.NewServeMux()
	for path, code := range map[string]int{"/ok": 200, "/moved": 302, "/missing": 404, "/broken": 500} {
		mux.HandleFunc(path, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", "/broken")
			w.WriteHeader(code)
		})
	}
	mux.HandleFunc("/slow", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	srv := httptest.NewServer(mux)
	defer srv.Close()
	closed := httptest.NewServer(mux)
	closed.Close()

	for url, want := range map[string]string{
		srv.URL + "/ok": "", srv.URL + "/moved": "", srv.URL + "/missing": "status 404", srv.URL + "/broken": "status 500",
		srv.URL + "/slow": "timeout", closed.URL: "connection refused", "http://nope.invalid/": "host not found", "://": "bad probe URL",
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		latency, problem := New().Probe(ctx, url)
		cancel()
		if url == "http://nope.invalid/" && problem == "timeout" {
			continue // a slow resolver
		}
		require.Equal(t, want, problem, url)
		require.Equal(t, want == "" || want[0] == 's', latency > 0, "only answers have a latency: %s", url)
	}
}
