//go:build integration

package pg_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/orchestrator/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/app"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/domain"
	"github.com/frozenlake208/container-management-system/internal/testutil"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

type noMetrics struct{}

func (noMetrics) Started(domain.Type, string)                 {}
func (noMetrics) Finished(domain.Type, string, time.Duration) {}

var caller = identity.Caller{UserID: uuid.New(), Role: identity.Developer}

// newService stands for one orchestrator process; two on one database are a
// restart, or two replicas.
func newService(t *testing.T, db *pgxpool.Pool, step time.Duration) *app.Service {
	t.Helper()
	return app.New(pg.New(db), domain.NewEngine(domain.Timeouts{Step: step, Pull: step}), testutil.Logger(t), noMetrics{})
}

func spec() contracts.ContainerSpec {
	return contracts.ContainerSpec{Name: "web", Image: "nginx", CPUMillis: 100, MemoryMiB: 64, Env: map[string]string{"TOKEN": "s3cr3t"}}
}

func last(t *testing.T, db *pgxpool.Pool) contracts.Envelope {
	t.Helper()
	var e contracts.Envelope
	require.NoError(t, db.QueryRow(t.Context(), `SELECT payload FROM outbox ORDER BY created_at DESC, id DESC LIMIT 1`).Scan(&e))
	return e
}

// sent does what the outbox relay does once Kafka has the messages.
func sent(t *testing.T, db *pgxpool.Pool) {
	t.Helper()
	_, err := db.Exec(t.Context(), `UPDATE outbox SET published_at = clock_timestamp() WHERE published_at IS NULL`)
	require.NoError(t, err)
}

func reply(t *testing.T, s *app.Service, cmd contracts.Envelope, p contracts.Payload) {
	t.Helper()
	r, err := cmd.Reply(p, time.Now())
	require.NoError(t, err)
	require.NoError(t, s.HandleReply(t.Context(), r))
}

func TestSagaSurvivesRestart_FR_OR_02_FR_OR_05(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "orchestrator")
	st, err := newService(t, db, time.Minute).StartCreate(t.Context(), caller, spec(), nil)
	require.NoError(t, err)
	// Every reply is handled by a process that has never seen the saga.
	for _, p := range []contracts.Payload{contracts.QuotaReserved{}, contracts.ImagePulled{}, contracts.ContainerCreated{DockerID: "d"}} {
		reply(t, newService(t, db, time.Minute), last(t, db), p)
	}
	pull := contracts.PullImage{}
	var stored string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT payload->'payload' FROM outbox WHERE payload->>'type' = 'PullImage'`).Scan(&pull))
	require.Equal(t, "s3cr3t", pull.Spec.Env["TOKEN"], "the participant gets the real value")
	reply(t, newService(t, db, time.Minute), last(t, db), contracts.ContainerStarted{})

	g, steps, err := newService(t, db, time.Minute).Get(t.Context(), caller, st.SagaID)
	require.NoError(t, err)
	require.Equal(t, domain.Completed, g.Status)
	require.Equal(t, st.ContainerID, g.ContainerID)
	require.Len(t, steps, 4)
	for i, s := range steps {
		require.Equal(t, i+1, s.Step)
		require.Equal(t, domain.StepSucceeded, s.Status)
		require.NotNil(t, s.FinishedAt)
	}
	require.NoError(t, db.QueryRow(t.Context(),
		`SELECT string_agg(s::text, '') || (SELECT string_agg(g::text, '') FROM sagas g) FROM saga_steps s`).Scan(&stored))
	require.NotContains(t, stored, "s3cr3t", "a finished saga keeps no env values")
	require.Contains(t, stored, "[REDACTED]")
}

func TestScannersDoNotCollide_FR_OR_03(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "orchestrator")
	s := newService(t, db, time.Millisecond)
	for i := range 40 {
		sp := spec()
		sp.Name += strings.Repeat("x", i)
		_, err := s.StartCreate(t.Context(), caller, sp, nil)
		require.NoError(t, err)
	}
	sent(t, db)
	time.Sleep(20 * time.Millisecond)
	slow := newService(t, db, time.Hour) // so that the undo commands do not expire as well
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := slow.Scan(t.Context()); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var sagas, undos int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(DISTINCT saga_id), count(*) FROM saga_steps WHERE direction = 'compensate'`).Scan(&sagas, &undos))
	require.Equal(t, 40, sagas, "every saga is timed out")
	require.Equal(t, 40, undos, "exactly once")
	in, err := pg.New(db).InFlight(t.Context())
	require.NoError(t, err)
	require.InDelta(t, 40, in[0].Value, 0)
	require.Len(t, in, 2, "types without sagas report zero")
}

// While Kafka is down a command waits in the outbox. That time does not count
// against the step, so the request is carried out after the outage.
func TestDeadlineStartsWhenCommandIsSent_NFR_06_FR_OR_03(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "orchestrator")
	const step = 500 * time.Millisecond
	s := newService(t, db, step)
	_, err := s.StartCreate(t.Context(), caller, spec(), nil)
	require.NoError(t, err)
	due := func() int {
		ids, err := pg.New(db).Due(t.Context(), time.Now(), 10)
		require.NoError(t, err)
		return len(ids)
	}
	time.Sleep(step + 100*time.Millisecond)
	require.Zero(t, due(), "not sent yet")
	sent(t, db)
	require.Zero(t, due(), "just sent: the participant gets its full time")
	time.Sleep(step + 100*time.Millisecond)
	require.Equal(t, 1, due())
}

func TestConcurrentRequestsWithOneKey_FR_GW_06(t *testing.T) {
	t.Parallel()
	db := testutil.Database(t, "orchestrator")
	s := newService(t, db, time.Minute)
	key := &app.Idempotency{Key: "k", Hash: []byte("h")}
	var mu sync.Mutex
	got := map[uuid.UUID]int{}
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			st, err := s.StartCreate(t.Context(), caller, spec(), key)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			got[st.SagaID]++
		})
	}
	wg.Wait()
	require.Len(t, got, 1, "everyone is told about the same saga")
	var sagas, commands int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM sagas), (SELECT count(*) FROM outbox)`).Scan(&sagas, &commands))
	require.Equal(t, 1, sagas)
	require.Equal(t, 1, commands)

	// After 24 hours the key is free again, even before the cleanup ran.
	_, err := db.Exec(t.Context(), `UPDATE idempotency_keys SET created_at = now() - interval '25 hours'`)
	require.NoError(t, err)
	p, err := s.FindReplay(t.Context(), caller, *key)
	require.NoError(t, err)
	require.Nil(t, p)
	st, err := s.StartCreate(t.Context(), caller, spec(), &app.Idempotency{Key: "k", Hash: []byte("other")})
	require.NoError(t, err)
	require.False(t, st.Replayed)
	require.NotContains(t, got, st.SagaID)
	require.NoError(t, s.PurgeKeys(t.Context()))
	p, err = s.FindReplay(t.Context(), caller, app.Idempotency{Key: "k", Hash: []byte("other")})
	require.NoError(t, err)
	require.Equal(t, st.SagaID, p.SagaID, "fresh keys survive the cleanup")
}
