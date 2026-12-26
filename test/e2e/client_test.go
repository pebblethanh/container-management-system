//go:build e2e

// Package e2e tests a running stack (make up or make up-core) through its
// public API. It reads .env for the operator's key. Tests that break a service
// use the docker command.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const image = "nginx:1.27-alpine"

func setting(t *testing.T, name string) string {
	t.Helper()
	if v := os.Getenv(name); v != "" {
		return v
	}
	b, err := os.ReadFile("../../.env")
	require.NoError(t, err, "start the stack first: make up")
	m := regexp.MustCompile(`(?m)^` + name + `=(.*)$`).FindSubmatch(b)
	require.NotNil(t, m, name)
	return string(m[1])
}

type user struct {
	t    *testing.T
	base string
	key  string
	id   string
}

type reply struct {
	status int
	header http.Header
	body   []byte
}

func (r reply) into(t *testing.T, v any) {
	t.Helper()
	require.NoError(t, json.Unmarshal(r.body, v), string(r.body))
}

func (u user) try(method, path string, body any, header ...string) (reply, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return reply{}, err
		}
		rd = bytes.NewReader(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, u.base+path, rd)
	if err != nil {
		return reply{}, err
	}
	req.Header.Set("X-API-Key", u.key)
	for i := 0; i < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return reply{}, err
	}
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	return reply{res.StatusCode, res.Header, b}, err
}

func (u user) do(want int, method, path string, body any, header ...string) reply {
	u.t.Helper()
	r, err := u.try(method, path, body, header...)
	require.NoError(u.t, err)
	require.Equal(u.t, want, r.status, "%s %s: %s", method, path, r.body)
	return r
}

type quota struct {
	Containers int `json:"max_containers"`
	CPU        int `json:"max_cpu_millis"`
	Memory     int `json:"max_memory_mib"`
}

func operator(t *testing.T) user {
	return user{t: t, base: "http://localhost:" + setting(t, "GATEWAY_PORT"), key: setting(t, "BOOTSTRAP_OPERATOR_API_KEY")}
}

// newUser gives the test its own user, so tests cannot disturb each other. Its
// containers are deleted when the test ends.
func newUser(t *testing.T, containers int) user {
	t.Helper()
	op := operator(t)
	var out struct {
		ID  string `json:"id"`
		Key struct {
			Key string `json:"api_key"`
		} `json:"key"`
	}
	op.do(201, "POST", "/v1/admin/users", map[string]any{
		"email": "e2e-" + uuid.NewString() + "@example.com", "quota": quota{containers, 100000, 100000},
	}).into(t, &out)
	u := user{t: t, base: op.base, key: out.Key.Key, id: out.ID}
	t.Cleanup(func() {
		for _, c := range u.list() {
			if c.State == "RUNNING" || c.State == "STOPPED" || c.State == "FAILED" {
				if r, err := u.try("DELETE", "/v1/containers/"+c.ID, nil); err != nil || r.status != 202 {
					t.Logf("cleanup of %s: %v %s", c.ID, err, r.body)
				}
			}
		}
	})
	return u
}

type container struct {
	ID    string `json:"id"`
	State string `json:"state"`
	Ports []struct {
		Host int `json:"host"`
	} `json:"ports"`
	Stats *struct {
		Memory int64 `json:"memory_bytes"`
	} `json:"stats"`
}

type saga struct {
	ID          string `json:"saga_id"`
	ContainerID string `json:"container_id"`
}

type sagaState struct {
	Status string `json:"status"`
	Error  string `json:"error"`
	Step   int    `json:"current_step"`
	Steps  []struct {
		Name      string `json:"name"`
		Direction string `json:"direction"`
		Status    string `json:"status"`
	} `json:"steps"`
}

func (s sagaState) names(direction string) string {
	var out []string
	for _, st := range s.Steps {
		if st.Direction == direction {
			out = append(out, st.Name)
		}
	}
	return strings.Join(out, " ")
}

func spec(name string) map[string]any {
	return map[string]any{
		"name": name, "image": image, "cpu_millis": 100, "memory_mib": 32, "health_path": "/",
		"ports": []map[string]any{{"container": 80}}, "env": map[string]string{"SECRET": "s3cr3t-" + name},
	}
}

func (u user) create(body map[string]any, header ...string) saga {
	u.t.Helper()
	var s saga
	r := u.do(202, "POST", "/v1/containers", body, header...)
	r.into(u.t, &s)
	require.Equal(u.t, "/v1/sagas/"+s.ID, r.header.Get("Location"))
	return s
}

func (u user) list() []container {
	u.t.Helper()
	var out struct {
		Containers []container `json:"containers"`
	}
	u.do(200, "GET", "/v1/containers?page_size=200", nil).into(u.t, &out)
	return out.Containers
}

func (u user) get(id string) container {
	u.t.Helper()
	var c container
	u.do(200, "GET", "/v1/containers/"+id, nil).into(u.t, &c)
	return c
}

func (u user) saga(id string) sagaState {
	u.t.Helper()
	var s sagaState
	u.do(200, "GET", "/v1/sagas/"+id, nil).into(u.t, &s)
	return s
}

// finish waits for a saga to end.
func (u user) finish(id string, want string, within time.Duration) sagaState {
	u.t.Helper()
	deadline := time.Now().Add(within)
	for {
		s := u.saga(id)
		if s.Status == want {
			return s
		}
		if time.Now().After(deadline) || s.Status == "COMPLETED" || s.Status == "COMPENSATED" || s.Status == "FAILED_NEEDS_ATTENTION" {
			require.Equal(u.t, want, s.Status, "%+v", s)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (u user) used() int {
	u.t.Helper()
	var q struct {
		Usage struct {
			Containers int `json:"containers"`
		} `json:"usage"`
	}
	u.do(200, "GET", "/v1/me/quota", nil).into(u.t, &q)
	return q.Usage.Containers
}

func docker(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.CommandContext(t.Context(), "docker", args...).CombinedOutput()
	require.NoError(t, err, "docker %v: %s", args, out)
	return strings.TrimSpace(string(out))
}

// dockerContainers counts what the user has in Docker, whatever the API says.
func (u user) dockerContainers() int {
	u.t.Helper()
	return len(strings.Fields(docker(u.t, "ps", "-aq", "--filter", "label=cms.owner="+u.id)))
}

// metric reads one series from a service's admin port. ok is false when the
// series does not exist.
func metric(t *testing.T, port int, series string) (v float64, ok bool) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "GET", fmt.Sprintf("http://localhost:%d/metrics", port), nil)
	require.NoError(t, err)
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	b, err := io.ReadAll(res.Body)
	require.NoError(t, err)
	for line := range strings.Lines(string(b)) {
		if rest, found := strings.CutPrefix(line, series+" "); found {
			v, err := strconv.ParseFloat(strings.TrimSpace(rest), 64)
			require.NoError(t, err)
			return v, true
		}
	}
	return 0, false
}
