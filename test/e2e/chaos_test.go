//go:build e2e

package e2e

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func chaos(t *testing.T) {
	t.Helper()
	if os.Getenv("CHAOS") == "" {
		t.Skip("breaks the running stack; run make chaos")
	}
}

// createMany starts n containers at once and returns the accepted sagas. A
// request may fail while the gateway or orchestrator is down; it is sent again
// with the same Idempotency-Key, as a client should.
func (u user) createMany(prefix string, n int) <-chan []saga {
	out := make(chan []saga, 1)
	go func() {
		sagas := make([]saga, n)
		var wg sync.WaitGroup
		for i := range n {
			wg.Go(func() {
				name := fmt.Sprintf("%s-%d", prefix, i)
				deadline := time.Now().Add(2 * time.Minute)
				for {
					r, err := u.try("POST", "/v1/containers", spec(name), "Idempotency-Key", name)
					if err == nil && r.status == 202 {
						if err := json.Unmarshal(r.body, &sagas[i]); err != nil {
							u.t.Error(err)
						}
						return
					}
					if time.Now().After(deadline) {
						u.t.Errorf("create %s: %v %s", name, err, r.body)
						return
					}
					time.Sleep(300 * time.Millisecond)
				}
			})
		}
		wg.Wait()
		out <- sagas
	}()
	return out
}

func start(name string) {
	_ = exec.Command("docker", "start", name).Run() //nolint:gosec,noctx // runs in cleanups
}

// Each service in turn, and Postgres, is killed at a random moment while
// containers are created, and again while they are deleted.
func TestKillEachService_NFR_05(t *testing.T) {
	chaos(t)
	for _, svc := range []string{"orchestrator", "container-service", "user-service", "monitor-service", "gateway", "postgres"} {
		t.Run(svc, func(t *testing.T) {
			const n = 6
			name := "cms-" + svc + "-1"
			t.Cleanup(func() { start(name) })
			u := newUser(t, n)
			kill := func() time.Time {
				delay := time.Duration(100+rand.IntN(900)) * time.Millisecond //nolint:gosec // not a secret
				time.Sleep(delay)
				docker(t, "kill", name)
				time.Sleep(2 * time.Second)
				docker(t, "start", name)
				t.Logf("killed %s after %s", svc, delay)
				return time.Now()
			}
			pending := u.createMany("c", n)
			restarted := kill()
			got := u.settle(<-pending, 2*time.Minute-time.Since(restarted))
			t.Logf("creates: %v, %s after the restart", got, time.Since(restarted).Round(100*time.Millisecond))
			require.Zero(t, got["FAILED_NEEDS_ATTENTION"])
			require.Equal(t, got["COMPLETED"], u.dockerContainers(), "no orphans, none missing")
			r, err := u.retrying(200, "GET", "/v1/me/quota", nil)
			require.NoError(t, err)
			require.Contains(t, string(r.body), fmt.Sprintf(`"containers":%d`, got["COMPLETED"]))

			done := make(chan struct{})
			go func() { defer close(done); u.deleteAll(2 * time.Minute) }()
			kill()
			<-done
			require.Zero(t, u.dockerContainers())
			require.Eventually(t, func() bool { // 503 while the service is starting
				r, err := u.try("GET", "/v1/me/quota", nil)
				return err == nil && r.status == 200 && bytes.Contains(r.body, []byte(`"usage":{"containers":0`))
			}, 30*time.Second, 300*time.Millisecond, "the quota is released")
		})
	}
}

// Kafka hangs for 60 s. Requests are still accepted, wait in the outbox, and
// are carried out afterwards.
func TestKafkaOutage_NFR_06(t *testing.T) {
	chaos(t)
	const n = 15
	u := newUser(t, n)
	docker(t, "pause", "cms-kafka-1")
	t.Cleanup(func() { _ = exec.Command("docker", "unpause", "cms-kafka-1").Run() }) //nolint:noctx // cleanup
	paused := time.Now()
	sagas := <-u.createMany("k", n)
	t.Logf("%d requests accepted without Kafka in %s", n, time.Since(paused).Round(time.Millisecond))
	require.Less(t, time.Since(paused), 10*time.Second)
	require.Eventually(t, func() bool {
		v, _ := metric(t, 9102, `outbox_pending_messages{service="orchestrator"}`)
		return v >= n
	}, 30*time.Second, time.Second, "the outbox holds the commands")
	time.Sleep(60*time.Second - time.Since(paused))
	docker(t, "unpause", "cms-kafka-1")
	back := time.Now()
	got := u.settle(sagas, 2*time.Minute)
	t.Logf("after 60 s without Kafka: %v, all within %s", got, time.Since(back).Round(100*time.Millisecond))
	require.Zero(t, got["FAILED_NEEDS_ATTENTION"])
	require.Equal(t, n, got["COMPLETED"]+got["COMPENSATED"])
	require.Equal(t, got["COMPLETED"], u.dockerContainers())
	require.Eventually(t, func() bool {
		v, ok := metric(t, 9102, `outbox_pending_messages{service="orchestrator"}`)
		return ok && v == 0
	}, 30*time.Second, 500*time.Millisecond, "the backlog drains")
}

// SIGTERM while sagas run: every service exits by itself with status 0.
func TestGracefulShutdown_NFR_11(t *testing.T) {
	chaos(t)
	u := newUser(t, 30)
	for i, svc := range []string{"monitor-service", "container-service", "user-service", "orchestrator", "gateway"} {
		name := "cms-" + svc + "-1"
		t.Cleanup(func() { start(name) })
		pending := u.createMany(fmt.Sprintf("g%d", i), 4)
		time.Sleep(200 * time.Millisecond)
		begin := time.Now()
		docker(t, "stop", name)
		took := time.Since(begin)
		require.Equal(t, "0", docker(t, "inspect", "-f", "{{.State.ExitCode}}", name), svc)
		require.Less(t, took, 21*time.Second, svc)
		t.Logf("%s stopped in %s", svc, took.Round(10*time.Millisecond))
		docker(t, "start", name)
		require.Equal(t, map[string]int{"COMPLETED": 4}, u.settle(<-pending, 2*time.Minute))
	}
}
