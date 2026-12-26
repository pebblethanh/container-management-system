//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// retrying sends a request again while the rate limiter or an outage refuses it.
func (u user) retrying(want int, method, path string, body any) (reply, error) {
	deadline := time.Now().Add(2 * time.Minute)
	for {
		r, err := u.try(method, path, body)
		if err == nil && r.status == want {
			return r, nil
		}
		if err == nil && r.status != 429 && r.status < 500 || time.Now().After(deadline) {
			return r, fmt.Errorf("%s %s: status %d %s: %w", method, path, r.status, r.body, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// settle waits until every saga has ended and counts the final statuses.
func (u user) settle(sagas []saga, within time.Duration) map[string]int {
	u.t.Helper()
	deadline := time.Now().Add(within)
	out := map[string]int{}
	for _, s := range sagas {
		for {
			var st sagaState
			r, err := u.retrying(200, "GET", "/v1/sagas/"+s.ID, nil)
			require.NoError(u.t, err)
			r.into(u.t, &st)
			if st.Status != "RUNNING_STEP" && st.Status != "COMPENSATING" {
				out[st.Status]++
				break
			}
			require.True(u.t, time.Now().Before(deadline), "saga %s still %s at step %d after %s", s.ID, st.Status, st.Step, within)
			time.Sleep(100 * time.Millisecond)
		}
	}
	return out
}

// 50 requests at once compete for 10 places.
func TestConcurrentCreates_NFR_03(t *testing.T) {
	const requests, places = 50, 10
	u := newUser(t, places)
	sagas := make([]saga, requests)
	var wg sync.WaitGroup
	start := time.Now()
	for i := range sagas {
		wg.Go(func() {
			r, err := u.retrying(202, "POST", "/v1/containers", spec(fmt.Sprintf("c%d", i)))
			if err == nil {
				err = json.Unmarshal(r.body, &sagas[i])
			}
			if err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	require.False(t, t.Failed())
	require.Equal(t, map[string]int{"COMPLETED": places, "COMPENSATED": requests - places}, u.settle(sagas, 2*time.Minute))
	t.Logf("%d sagas ended in %s", requests, time.Since(start).Round(time.Millisecond))
	require.Equal(t, places, u.used())
	require.Equal(t, places, u.dockerContainers())
}

// Containers removed behind the system's back are noticed within two cycles of
// the reconciler (60 s each).
func TestDriftIsFound_NFR_07_FR_CS_06(t *testing.T) {
	t.Parallel()
	const n = 3
	u := newUser(t, n)
	var ids []string
	for i := range n {
		s := u.create(spec(fmt.Sprintf("d%d", i)))
		u.finish(s.ID, "COMPLETED", 60*time.Second)
		ids = append(ids, s.ContainerID)
	}
	for _, id := range ids {
		docker(t, "rm", "-f", "cms-"+id)
	}
	start := time.Now()
	for _, id := range ids {
		require.Eventually(t, func() bool { return u.get(id).State == "FAILED" }, 2*time.Minute-time.Since(start), time.Second)
	}
	t.Logf("%d of %d found after %s", n, n, time.Since(start).Round(time.Second))
}

func TestDockerSettings_FR_CS_01_FR_CS_03_NFR_08(t *testing.T) {
	t.Parallel()
	u := newUser(t, 1)
	s := u.create(spec("safe"))
	u.finish(s.ID, "COMPLETED", 60*time.Second)
	require.Equal(t, "false [no-new-privileges]",
		docker(t, "inspect", "-f", "{{.HostConfig.Privileged}} {{.HostConfig.SecurityOpt}}", "cms-"+s.ContainerID))
	require.Equal(t, fmt.Sprintf("100000000 33554432 unless-stopped %s %s %s", u.id, s.ContainerID, s.ID),
		docker(t, "inspect", "-f", `{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.RestartPolicy.Name}} {{index .Config.Labels "cms.owner"}} {{index .Config.Labels "cms.container_id"}} {{index .Config.Labels "cms.saga_id"}}`, "cms-"+s.ContainerID))
	for _, svc := range []string{"gateway", "user-service", "orchestrator", "container-service", "monitor-service"} {
		mounts := docker(t, "inspect", "-f", "{{range .Mounts}}{{.Source}} {{end}}", "cms-"+svc+"-1")
		require.Equal(t, svc == "container-service", strings.Contains(mounts, "docker.sock"), svc)
	}
}

// One search by saga_id shows the workflow across services. Needs the ELK
// stack, so it is skipped after `make up-core`.
func TestLogsOfOneSaga_FR_GW_03(t *testing.T) {
	t.Parallel()
	search := func(q string) (services map[string]bool, body string, err error) {
		req, err := http.NewRequestWithContext(t.Context(), "GET", "http://localhost:9200/cms-logs-*/_search?size=100&q="+url.QueryEscape(q), nil)
		if err != nil {
			return nil, "", err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return nil, "", err
		}
		defer func() { _ = res.Body.Close() }()
		var out struct {
			Hits struct {
				Hits []struct {
					Source json.RawMessage `json:"_source"`
				} `json:"hits"`
			} `json:"hits"`
		}
		err = json.NewDecoder(res.Body).Decode(&out)
		services = map[string]bool{}
		for _, h := range out.Hits.Hits {
			var line struct {
				Service string `json:"service"`
			}
			if err := json.Unmarshal(h.Source, &line); err != nil {
				return nil, "", err
			}
			services[line.Service] = true
			body += string(h.Source)
		}
		return services, body, err
	}
	if _, _, err := search("*"); err != nil {
		t.Skip("Elasticsearch is not running: ", err)
	}
	u := newUser(t, 1)
	s := u.create(spec("traced"))
	u.finish(s.ID, "COMPLETED", 60*time.Second)
	want := map[string]bool{"gateway": true, "orchestrator": true, "user-service": true, "container-service": true}
	var body string
	require.Eventually(t, func() bool {
		got, b, err := search("saga_id:" + s.ID)
		body = b
		return err == nil && fmt.Sprint(got) == fmt.Sprint(want) && strings.Contains(b, `"COMPLETED"`)
	}, 45*time.Second, 500*time.Millisecond)
	require.NotContains(t, body, "s3cr3t", "values of environment variables are never logged")
	require.NotContains(t, body, u.key)
}

// NFR-04, part of `make load`: SCALE containers with a health endpoint, probed
// every 15 s.
func TestProbeCycleAtScale_NFR_04(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("SCALE"))
	if n == 0 {
		t.Skip("set SCALE to the number of containers, or run make load")
	}
	// Every container takes two or more entries in the kernel's neighbour (ARP)
	// table, which all containers of a host share. The default limit is 1024;
	// when it is reached, connections fail all over the host.
	if b, err := os.ReadFile("/proc/sys/net/ipv4/neigh/default/gc_thresh3"); err == nil {
		limit, _ := strconv.Atoi(strings.TrimSpace(string(b)))
		if limit < 4*n {
			t.Fatalf("the kernel allows %d neighbour entries, too few for %d containers. Raise the limit until the next reboot:\n"+
				"sudo sysctl -w net.ipv4.neigh.default.gc_thresh1=2048 net.ipv4.neigh.default.gc_thresh2=4096 net.ipv4.neigh.default.gc_thresh3=8192", limit, n)
		}
	}
	// A web server of a few hundred kB: the test is about the probes, not nginx.
	const tiny = "cms-load-httpd:local"
	build := exec.CommandContext(t.Context(), "docker", "build", "-q", "-t", tiny, "-")
	build.Stdin = strings.NewReader("FROM busybox:1.37\nRUN mkdir /www && echo ok > /www/index.html\nCMD [\"httpd\",\"-f\",\"-p\",\"80\",\"-h\",\"/www\"]\n")
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))

	u := newUser(t, n)
	u.setQuota(quota{n, n * 10, n * 16})
	t.Cleanup(func() { u.deleteAll(10 * time.Minute) })
	start := time.Now()
	sagas := make([]saga, 0, n)
	for i := range n { // 16 MiB: with less, runc is sometimes killed while starting them
		requireMemory(t)
		r, err := u.retrying(202, "POST", "/v1/containers", map[string]any{
			"name": fmt.Sprintf("s%d", i), "image": tiny, "cpu_millis": 10, "memory_mib": 16, "health_path": "/", "ports": []map[string]any{{"container": 80}},
		})
		require.NoError(t, err)
		var s saga
		r.into(t, &s)
		sagas = append(sagas, s)
	}
	require.Equal(t, map[string]int{"COMPLETED": n}, u.settle(sagas, 10*time.Minute))
	t.Logf("%d containers running after %s", n, time.Since(start).Round(time.Second))

	read := func() (count, sum, under5, down float64) {
		count, _ = metric(t, 9104, "cms_probe_cycle_seconds_count")
		sum, _ = metric(t, 9104, "cms_probe_cycle_seconds_sum")
		under5, _ = metric(t, 9104, `cms_probe_cycle_seconds_bucket{le="5"}`)
		down, _ = metric(t, 9104, `cms_probes_total{result="down"}`)
		return count, sum, under5, down
	}
	c0, s0, u0, d0 := read()
	time.Sleep(62 * time.Second)
	c1, s1, u1, d1 := read()
	t.Logf("%d targets: %.0f cycles, %.2f s on average, %.0f of them under 5 s, %.0f failed probes", n, c1-c0, (s1-s0)/(c1-c0), u1-u0, d1-d0)
	require.GreaterOrEqual(t, c1-c0, 4.0, "a cycle every 15 s")
	require.Zero(t, d1-d0, "every container is healthy")
	require.Equal(t, c1-c0, u1-u0, "every cycle takes less than 5 s")
}

// requireMemory stops the test before the machine runs out of memory.
func requireMemory(t *testing.T) {
	t.Helper()
	b, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return // not Linux
	}
	for line := range strings.Lines(string(b)) {
		var kib int
		if _, err := fmt.Sscanf(line, "MemAvailable: %d kB", &kib); err == nil {
			require.Greater(t, kib, 1500*1024, "less than 1.5 GB of memory left; use a smaller SCALE")
		}
	}
}

func (u user) setQuota(q quota) {
	u.t.Helper()
	operator(u.t).do(200, "PUT", "/v1/admin/users/"+u.id+"/quota", q)
}

// deleteAll deletes every container of the user and waits until they are gone.
func (u user) deleteAll(within time.Duration) {
	u.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	for ctx.Err() == nil {
		r, err := u.retrying(200, "GET", "/v1/containers?page_size=200", nil)
		require.NoError(u.t, err)
		var page struct {
			Containers []container `json:"containers"`
		}
		r.into(u.t, &page)
		if len(page.Containers) == 0 {
			return
		}
		for _, c := range page.Containers {
			if c.State == "RUNNING" || c.State == "STOPPED" || c.State == "FAILED" {
				_, _ = u.retrying(202, "DELETE", "/v1/containers/"+c.ID, nil) // 409 when already being deleted
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	u.t.Error("containers were not deleted in time")
}
