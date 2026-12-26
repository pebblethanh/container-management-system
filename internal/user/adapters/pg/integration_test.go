//go:build integration

package pg_test

import (
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/testutil"
	"github.com/frozenlake208/container-management-system/internal/user/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/user/app"
	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/identity"
)

var operator = identity.Caller{UserID: uuid.New(), Role: identity.Operator}

// 20 sagas race for a quota of 10: exactly 10 may win.
func TestParallelReservations_FR_US_03_FR_US_04_NFR_03(t *testing.T) {
	db := testutil.Database(t, "users")
	svc := app.New(pg.New(db), testutil.Logger(t), domain.Quota{MaxContainers: 10, MaxCPUMillis: 100000, MaxMemoryMiB: 100000})
	a, err := svc.CreateUser(t.Context(), operator, "dev@example.com", "", nil)
	require.NoError(t, err)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 20 {
		wg.Go(func() {
			cmd, err := contracts.NewEnvelope(contracts.ReserveQuota{UserID: a.User.ID, CPUMillis: 10, MemoryMiB: 10}, time.Now())
			if err != nil {
				t.Error(err)
				return
			}
			cmd.SagaID = uuid.New()
			<-start
			for range 2 { // every message is also delivered twice
				if err := svc.HandleCommand(t.Context(), cmd); err != nil {
					t.Error(err)
				}
			}
		})
	}
	close(start)
	wg.Wait()

	count := func(kind string) (n int) {
		require.NoError(t, db.QueryRow(t.Context(),
			`SELECT count(DISTINCT payload->>'causation_id') FROM outbox WHERE payload->>'type' = $1`, kind).Scan(&n))
		return n
	}
	require.Equal(t, 10, count("QuotaReserved"))
	require.Equal(t, 10, count("QuotaRejected"))
	_, usage, err := svc.Quota(t.Context(), operator, a.User.ID)
	require.NoError(t, err)
	require.Equal(t, domain.Usage{Containers: 10, CPUMillis: 100, MemoryMiB: 100}, usage)
}

func TestKeysAreStoredHashed_FR_US_01_NFR_09(t *testing.T) {
	db := testutil.Database(t, "users")
	svc := app.New(pg.New(db), testutil.Logger(t), domain.Quota{MaxContainers: 1})
	a, err := svc.CreateUser(t.Context(), operator, "dev@example.com", "", nil)
	require.NoError(t, err)
	var stored []byte
	var row string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT key_hash, k::text FROM api_keys k`).Scan(&stored, &row))
	require.Equal(t, domain.HashKey(a.Plaintext), stored)
	require.NotContains(t, row, a.Plaintext[13:], "the secret part is nowhere in the table")

	_, err = svc.CreateUser(t.Context(), operator, "DEV@example.com", "", nil)
	require.ErrorIs(t, err, domain.ErrEmailTaken)
	_, _, err = svc.CreateAPIKey(t.Context(), operator, uuid.New())
	require.ErrorIs(t, err, domain.ErrUserNotFound)
	require.NoError(t, svc.RevokeAPIKey(t.Context(), operator, a.User.ID, a.Key.ID))
	require.NoError(t, svc.RevokeAPIKey(t.Context(), operator, a.User.ID, a.Key.ID), "revoking twice is fine")
	_, err = svc.Authenticate(t.Context(), domain.HashKey(a.Plaintext))
	require.ErrorIs(t, err, domain.ErrBadKey)
	require.ErrorIs(t, svc.RevokeAPIKey(t.Context(), operator, uuid.New(), a.Key.ID), domain.ErrKeyNotFound)

	saga := uuid.New()
	release, err := contracts.NewEnvelope(contracts.ReleaseQuota{UserID: uuid.New(), ReservationSagaID: saga}, time.Now())
	require.NoError(t, err)
	require.NoError(t, svc.HandleCommand(t.Context(), release), "releasing for an unknown user is a no-op")
}
