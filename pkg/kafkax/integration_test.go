//go:build integration

package kafkax_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/client"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/frozenlake208/container-management-system/internal/testutil"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/idempotency"
	"github.com/frozenlake208/container-management-system/pkg/kafkax"
	"github.com/frozenlake208/container-management-system/pkg/observability"
	"github.com/frozenlake208/container-management-system/pkg/outbox"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

type fixture struct {
	broker testutil.Broker
	db     *pgxpool.Pool
	prod   *kafkax.Producer
}

func setup(t *testing.T) fixture {
	t.Helper()
	f := fixture{broker: testutil.Kafka(t), db: testutil.Database(t, "containers")}
	var err error
	f.prod, err = kafkax.NewProducer(f.broker.Config)
	require.NoError(t, err)
	t.Cleanup(f.prod.Close)
	require.NoError(t, f.prod.EnsureTopics(t.Context(), f.broker.Config))
	return f
}

func (f fixture) relay(t *testing.T) (stop func()) {
	t.Helper()
	return testutil.Go(t, outbox.NewRelay(f.db, f.prod, "test", testutil.Logger(t), observability.NewRegistry()).Run)
}

func (f fixture) consume(t *testing.T, group, topic string, h kafkax.Handler) (stop func()) {
	t.Helper()
	c, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Kafka: f.broker.Config, Group: group, Topics: []string{topic}, Handle: h, IsOutage: pgutil.IsUnavailable,
	}, testutil.Logger(t), observability.NewRegistry())
	require.NoError(t, err)
	return testutil.Go(t, c.Run)
}

func command(t *testing.T) contracts.Envelope {
	t.Helper()
	e, err := contracts.NewEnvelope(contracts.StartContainer{ContainerID: uuid.New()}, time.Now())
	require.NoError(t, err)
	e.SagaID = uuid.New()
	return e
}

func (f fixture) add(t *testing.T, topic, key string, e contracts.Envelope) {
	t.Helper()
	ctx := observability.WithRequestID(t.Context(), "req-"+key)
	require.NoError(t, pgutil.InTx(ctx, f.db, func(tx pgx.Tx) error { return outbox.Add(ctx, tx, topic, key, e, "") }))
}

func wait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	require.Eventually(t, cond, 40*time.Second, 20*time.Millisecond, what)
}

// A message delivered twice is handled once, and its reply is sent again.
func TestDuplicateMessageIsProcessedOnce(t *testing.T) {
	f := setup(t)
	f.relay(t)
	cmd := command(t)
	mine := func(e contracts.Envelope) bool { return e.SagaID == cmd.SagaID }

	var mu sync.Mutex
	handled, deliveries := 0, 0
	f.consume(t, "dup-worker", contracts.TopicContainerCommands, func(ctx context.Context, e contracts.Envelope) error {
		if !mine(e) {
			return nil
		}
		err := pgutil.InTx(ctx, f.db, func(tx pgx.Tx) error {
			dup, err := idempotency.Begin(ctx, tx, e)
			if err != nil || dup {
				return err
			}
			mu.Lock()
			handled++
			mu.Unlock()
			return idempotency.Reply(ctx, tx, contracts.TopicContainerReplies, e, contracts.ContainerStarted{})
		})
		mu.Lock()
		deliveries++
		mu.Unlock()
		return err
	})
	var replies []contracts.Envelope
	var requestID string
	f.consume(t, "dup-replies", contracts.TopicContainerReplies, func(ctx context.Context, e contracts.Envelope) error {
		if mine(e) {
			mu.Lock()
			defer mu.Unlock()
			replies, requestID = append(replies, e), observability.RequestID(ctx)
		}
		return nil
	})
	// Bypass the outbox, whose primary key would refuse the same message twice.
	raw := mustJSON(t, cmd)
	h := map[string]string{contracts.HeaderRequestID: "req-1"}
	rec := outbox.Record{Topic: contracts.TopicContainerCommands, Key: "k", Value: raw, Headers: h}
	for _, err := range f.prod.Publish(t.Context(), []outbox.Record{rec, rec}) {
		require.NoError(t, err)
	}
	wait(t, "two replies", func() bool { mu.Lock(); defer mu.Unlock(); return len(replies) == 2 })
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, 2, deliveries)
	require.Equal(t, 1, handled)
	require.NotEqual(t, replies[0].MessageID, replies[1].MessageID)
	require.Equal(t, cmd.MessageID, replies[1].CausationID)
	require.Equal(t, "req-1", requestID, "FR-GW-03: the request ID crosses Kafka twice")
}

// A poison message goes to the dead-letter topic after five attempts, and the
// messages behind it are still handled.
func TestPoisonMessageLandsInDLQ(t *testing.T) {
	f := setup(t)
	f.relay(t)
	poison, good := command(t), command(t)
	var mu sync.Mutex
	attempts, ok := 0, false
	f.consume(t, "poison", contracts.TopicQuotaCommands, func(_ context.Context, e contracts.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		switch e.MessageID {
		case poison.MessageID:
			attempts++
			return errors.New("cannot handle this")
		case good.MessageID:
			ok = true
		}
		return nil
	})
	require.NoError(t, f.prod.Publish(t.Context(), []outbox.Record{{Topic: contracts.TopicQuotaCommands, Key: "a", Value: []byte("not json")}})[0])
	f.add(t, contracts.TopicQuotaCommands, "a", poison)
	f.add(t, contracts.TopicQuotaCommands, "a", good)

	dlq, err := kgo.NewClient(kgo.SeedBrokers(f.broker.Config.Brokers...), kgo.ConsumeTopics(contracts.TopicQuotaCommands+contracts.DLQSuffix),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer dlq.Close()
	var dead []*kgo.Record
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	for len(dead) < 2 && ctx.Err() == nil {
		dead = append(dead, dlq.PollFetches(ctx).Records()...)
	}
	require.Len(t, dead, 2)
	headers := map[string]string{}
	for _, h := range dead[1].Headers {
		headers[h.Key] = string(h.Value)
	}
	require.Equal(t, "not json", string(dead[0].Value), "an undecodable message is not retried")
	require.Equal(t, "cannot handle this", headers["error"])
	require.Equal(t, "5", headers["attempts"])
	require.Equal(t, contracts.TopicQuotaCommands, headers["original_topic"])
	require.Equal(t, "a", string(dead[1].Key))
	wait(t, "good message", func() bool { mu.Lock(); defer mu.Unlock(); return ok })
	require.Equal(t, 5, attempts)
}

// Messages of one key stay in order while a slow key does not block others.
func TestOrderPerKeyAndNoHeadOfLineBlocking(t *testing.T) {
	f := setup(t)
	f.relay(t)
	const keys, each = 8, 30
	release := make(chan struct{})
	var mu sync.Mutex
	seen, total := map[string][]int{}, 0
	index := map[uuid.UUID]struct {
		key string
		n   int
	}{}
	require.NoError(t, pgutil.InTx(t.Context(), f.db, func(tx pgx.Tx) error {
		for n := range each {
			for k := range keys {
				e, key := command(t), fmt.Sprintf("key-%d", k)
				index[e.MessageID] = struct {
					key string
					n   int
				}{key, n}
				if err := outbox.Add(t.Context(), tx, contracts.TopicContainerEvents, key, e, ""); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	f.consume(t, "order", contracts.TopicContainerEvents, func(_ context.Context, e contracts.Envelope) error {
		i, mine := index[e.MessageID]
		if !mine {
			return nil
		}
		if i.key == "key-0" && i.n == 0 {
			<-release
		}
		mu.Lock()
		defer mu.Unlock()
		seen[i.key], total = append(seen[i.key], i.n), total+1
		return nil
	})
	wait(t, "every other key to finish while key-0 is stuck", func() bool { mu.Lock(); defer mu.Unlock(); return total == (keys-1)*each })
	close(release)
	wait(t, "all messages", func() bool { mu.Lock(); defer mu.Unlock(); return total == keys*each })
	for k, ns := range seen {
		require.IsIncreasing(t, ns, k)
	}
}

// Offsets are committed only for finished work: a restarted consumer sees what
// the previous one did not finish, and nothing else.
func TestRestartRedeliversOnlyUnfinished(t *testing.T) {
	f := setup(t)
	f.relay(t)
	done, stuck := command(t), command(t)
	started := make(chan struct{})
	finished := make(chan struct{})
	stop := f.consume(t, "restart", contracts.TopicQuotaReplies, func(ctx context.Context, e contracts.Envelope) error {
		switch e.MessageID {
		case done.MessageID:
			close(finished)
		case stuck.MessageID:
			close(started)
			<-time.After(300 * time.Millisecond) // longer than the test waits before stopping
			return errors.New("not finished")
		}
		return ctx.Err()
	})
	f.add(t, contracts.TopicQuotaReplies, "k", done)
	f.add(t, contracts.TopicQuotaReplies, "k", stuck)
	<-finished
	<-started
	stop()

	got := make(chan uuid.UUID, 10)
	f.consume(t, "restart", contracts.TopicQuotaReplies, func(_ context.Context, e contracts.Envelope) error {
		got <- e.MessageID
		return nil
	})
	select {
	case id := <-got:
		require.Equal(t, stuck.MessageID, id)
	case <-time.After(30 * time.Second):
		t.Fatal("the unfinished message was not redelivered")
	}
}

// NFR-06: messages written while Kafka is down are delivered after it returns.
// It runs last because it interrupts the shared broker.
func TestZOutboxSurvivesKafkaOutage_NFR_06(t *testing.T) {
	f := setup(t)
	f.relay(t)
	docker, err := client.New(client.FromEnv)
	require.NoError(t, err)
	defer func() { _ = docker.Close() }()
	id := f.broker.Container.GetContainerID()
	_, err = docker.ContainerPause(t.Context(), id, client.ContainerPauseOptions{})
	require.NoError(t, err)
	paused := true
	unpause := func() {
		if paused {
			_, err := docker.ContainerUnpause(context.Background(), id, client.ContainerUnpauseOptions{})
			require.NoError(t, err)
			paused = false
		}
	}
	defer unpause()

	want := map[uuid.UUID]bool{}
	for i := range 20 {
		e := command(t)
		want[e.MessageID] = true
		f.add(t, contracts.TopicContainerCommands, fmt.Sprint(i), e)
	}
	time.Sleep(12 * time.Second) // past the producer's delivery timeout
	var pending int
	require.NoError(t, f.db.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending))
	require.Equal(t, 20, pending, "nothing is marked sent while the broker is down")
	unpause()

	var mu sync.Mutex
	f.consume(t, "outage", contracts.TopicContainerCommands, func(_ context.Context, e contracts.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		delete(want, e.MessageID)
		return nil
	})
	wait(t, "all messages after recovery", func() bool { mu.Lock(); defer mu.Unlock(); return len(want) == 0 })
	wait(t, "backlog to drain", func() bool {
		return f.db.QueryRow(t.Context(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending) == nil && pending == 0
	})
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}
