// Package outbox implements the transactional outbox: Add stores a message in
// the caller's transaction, and Relay publishes stored messages in order.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const (
	channel      = "outbox"
	batchSize    = 500
	pollInterval = time.Second // a safety net: NOTIFY normally wakes the relay
	keepSent     = 7 * 24 * time.Hour
)

// Add stores e for publication when tx commits. The request ID and trace
// context in ctx travel with it. replyTo may be empty.
func Add(ctx context.Context, tx pgx.Tx, topic, key string, e contracts.Envelope, replyTo string) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("encode envelope: %w", err)
	}
	h := map[string]string{contracts.HeaderRequestID: observability.RequestID(ctx)}
	if replyTo != "" {
		h[contracts.HeaderReplyTo] = replyTo
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(h))
	headers, err := json.Marshal(h)
	if err != nil {
		return fmt.Errorf("encode headers: %w", err)
	}
	// clock_timestamp(), not now(): a transaction that waited for a row lock must
	// sort after the one it waited for.
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (id, topic, key, payload, headers, created_at)
		VALUES ($1, $2, $3, $4, $5, clock_timestamp())`, e.MessageID, topic, key, payload, headers); err != nil {
		return fmt.Errorf("write %s to outbox: %w", e.Type, err)
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, channel); err != nil {
		return fmt.Errorf("notify relay: %w", err)
	}
	return nil
}

// Record is a stored message ready to publish.
type Record struct {
	Topic, Key string
	Value      []byte
	Headers    map[string]string
}

// Publisher sends records in order and reports one error per record.
type Publisher interface {
	Publish(ctx context.Context, records []Record) []error
}

// Relay moves messages from the outbox table to a Publisher.
type Relay struct {
	db  *pgxpool.Pool
	pub Publisher
	log *slog.Logger
}

// NewRelay returns a relay and registers its backlog gauge.
func NewRelay(db *pgxpool.Pool, pub Publisher, service string, log *slog.Logger, reg prometheus.Registerer) *Relay {
	reg.MustRegister(observability.NewQueryCollector("outbox_pending_messages",
		"Messages stored but not yet published.", []string{"service"}, log,
		func(ctx context.Context) ([]observability.Sample, error) {
			var n float64
			err := db.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n)
			return []observability.Sample{{Value: n, Labels: []string{service}}}, err
		}))
	return &Relay{db, pub, log}
}

// Run publishes until ctx is cancelled, then flushes what is left.
func (r *Relay) Run(ctx context.Context) error {
	backoff := time.Duration(0)
	for ctx.Err() == nil {
		n, err := r.publishBatch(ctx)
		switch {
		case ctx.Err() != nil:
		case err != nil:
			backoff = min(max(2*backoff, 200*time.Millisecond), 5*time.Second)
			r.log.WarnContext(ctx, "outbox publish failed; will retry", "error", err, "backoff", backoff.String())
			sleep(ctx, backoff)
		case n == batchSize:
			backoff = 0
		default:
			backoff = 0
			r.wait(ctx)
		}
	}
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	for {
		n, err := r.publishBatch(fctx)
		if err != nil {
			r.log.WarnContext(fctx, "outbox not fully flushed; the next start continues", "error", err)
		}
		if err != nil || n == 0 {
			return nil
		}
	}
}

func (r *Relay) wait(ctx context.Context) {
	wctx, cancel := context.WithTimeout(ctx, pollInterval)
	defer cancel()
	conn, err := r.db.Acquire(wctx)
	if err != nil {
		sleep(ctx, 200*time.Millisecond)
		return
	}
	defer conn.Release()
	if _, err := conn.Exec(wctx, "LISTEN "+channel); err != nil {
		return
	}
	// A message may have been committed before LISTEN took effect.
	var pending bool
	if err := conn.QueryRow(wctx, `SELECT EXISTS (SELECT 1 FROM outbox WHERE published_at IS NULL)`).Scan(&pending); err != nil || pending {
		return
	}
	_, _ = conn.Conn().WaitForNotification(wctx) // a timeout just means "poll now"
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

// publishBatch publishes the oldest pending messages and returns how many it
// found. The advisory lock admits one relay per database at a time, which keeps
// messages in order when several instances run.
func (r *Relay) publishBatch(ctx context.Context) (int, error) {
	var n int
	err := pgx.BeginFunc(ctx, r.db, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock(hashtext('outbox-relay'))`).Scan(&locked); err != nil || !locked {
			return err
		}
		rows, err := tx.Query(ctx, `
			SELECT id, topic, key, payload, headers FROM outbox
			WHERE published_at IS NULL ORDER BY created_at, id LIMIT $1`, batchSize)
		if err != nil {
			return err
		}
		var ids [][16]byte
		var recs []Record
		var id [16]byte
		var rec Record
		if _, err := pgx.ForEachRow(rows, []any{&id, &rec.Topic, &rec.Key, &rec.Value, &rec.Headers}, func() error {
			ids, recs = append(ids, id), append(recs, rec)
			rec = Record{}
			return nil
		}); err != nil {
			return err
		}
		n = len(ids)
		if n == 0 {
			return nil
		}
		var sent [][16]byte
		var firstErr error
		for i, err := range r.pub.Publish(ctx, recs) {
			if err == nil {
				sent = append(sent, ids[i])
			} else if firstErr == nil {
				firstErr = fmt.Errorf("publish to %s: %w", recs[i].Topic, err)
			}
		}
		if len(sent) == 0 {
			return firstErr
		}
		if firstErr != nil {
			r.log.WarnContext(ctx, "some outbox messages were not published", "error", firstErr)
		}
		_, err = tx.Exec(ctx, `UPDATE outbox SET published_at = clock_timestamp() WHERE id = ANY($1)`, sent)
		return err
	})
	if err != nil {
		return n, fmt.Errorf("relay outbox batch: %w", err)
	}
	return n, nil
}

// Purge deletes messages published more than a week ago.
func (r *Relay) Purge(ctx context.Context) error {
	if _, err := r.db.Exec(ctx, `DELETE FROM outbox WHERE published_at < $1`, time.Now().Add(-keepSent)); err != nil {
		return fmt.Errorf("purge outbox: %w", err)
	}
	return nil
}
