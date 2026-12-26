//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The orchestrator is killed while sagas are in flight; after its restart every
// one of them ends. This test is not parallel: it would disturb the others.
func TestOrchestratorKilledMidSaga_NFR_05_FR_OR_02(t *testing.T) {
	const n = 10
	u := newUser(t, n)
	var sagas []saga
	for i := range n {
		sagas = append(sagas, u.create(spec(fmt.Sprintf("s%d", i))))
	}
	docker(t, "kill", "cms-orchestrator-1")
	u.do(503, "GET", "/v1/sagas/"+sagas[n-1].ID, nil)
	time.Sleep(time.Second)
	docker(t, "start", "cms-orchestrator-1")
	restarted := time.Now()
	require.Eventually(t, func() bool {
		r, err := u.try("GET", "/v1/sagas/"+sagas[0].ID, nil)
		return err == nil && r.status == 200
	}, 15*time.Second, 200*time.Millisecond, "the gateway finds the orchestrator again, even at a new address")
	for _, s := range sagas {
		u.finish(s.ID, "COMPLETED", 2*time.Minute)
	}
	t.Logf("%d sagas finished %s after the restart", n, time.Since(restarted).Round(time.Millisecond))
	require.Less(t, time.Since(restarted), 2*time.Minute)
	require.Equal(t, n, u.used())
	require.Equal(t, n, u.dockerContainers())
}
