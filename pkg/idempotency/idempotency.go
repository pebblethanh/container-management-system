// Package idempotency makes message handlers safe to run on redelivery. Begin
// claims a message inside the handler's transaction; a second delivery finds
// the claim, and the reply stored with it is sent again.
package idempotency

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/outbox"
)

type storedReply struct {
	Topic    string             `json:"topic"`
	Envelope contracts.Envelope `json:"envelope"`
}

// Begin claims e. When it returns true, e was handled before: its reply is
// queued again and the caller must do nothing but commit.
func Begin(ctx context.Context, tx pgx.Tx, e contracts.Envelope) (duplicate bool, err error) {
	tag, err := tx.Exec(ctx, `INSERT INTO processed_messages (message_id) VALUES ($1) ON CONFLICT DO NOTHING`, e.MessageID)
	if err != nil {
		return false, fmt.Errorf("claim message: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return false, nil
	}
	var raw []byte
	if err := tx.QueryRow(ctx, `SELECT reply FROM processed_messages WHERE message_id = $1`, e.MessageID).Scan(&raw); err != nil {
		return true, fmt.Errorf("load stored reply: %w", err)
	}
	if raw == nil {
		return true, nil
	}
	var r storedReply
	if err := json.Unmarshal(raw, &r); err != nil {
		return true, fmt.Errorf("decode stored reply: %w", err)
	}
	if r.Envelope.MessageID, err = uuid.NewV7(); err != nil {
		return true, fmt.Errorf("new message id: %w", err)
	}
	return true, outbox.Add(ctx, tx, r.Topic, r.Envelope.SagaID.String(), r.Envelope, "")
}

// Reply queues p as the answer to cmd and stores it for redeliveries. Replies
// are keyed by saga ID so one saga's replies stay in order.
func Reply(ctx context.Context, tx pgx.Tx, topic string, cmd contracts.Envelope, p contracts.Payload) error {
	e, err := cmd.Reply(p, time.Now())
	if err != nil {
		return err
	}
	raw, err := json.Marshal(storedReply{topic, e})
	if err != nil {
		return fmt.Errorf("encode reply: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE processed_messages SET reply = $2 WHERE message_id = $1`, cmd.MessageID, raw); err != nil {
		return fmt.Errorf("store reply: %w", err)
	}
	return outbox.Add(ctx, tx, topic, cmd.SagaID.String(), e, "")
}

// Purge forgets messages handled more than two weeks ago, longer than Kafka
// keeps them.
func Purge(ctx context.Context, db *pgxpool.Pool) error {
	if _, err := db.Exec(ctx, `DELETE FROM processed_messages WHERE processed_at < now() - interval '14 days'`); err != nil {
		return fmt.Errorf("purge processed messages: %w", err)
	}
	return nil
}
