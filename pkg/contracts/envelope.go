// Package contracts defines every message that crosses Kafka. Golden files in
// testdata pin the JSON, so a change that breaks a consumer breaks a test.
package contracts

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Version is the schema version of every payload in this package.
const Version = 1

// Topics.
const (
	TopicQuotaCommands     = "quota.commands"
	TopicQuotaReplies      = "quota.replies"
	TopicContainerCommands = "container.commands"
	TopicContainerReplies  = "container.replies"
	TopicContainerEvents   = "container.events"
	DLQSuffix              = ".dlq"
)

// Topics lists every topic; each also has a dead-letter topic.
var Topics = []string{
	TopicQuotaCommands, TopicQuotaReplies,
	TopicContainerCommands, TopicContainerReplies, TopicContainerEvents,
}

// Kafka header names.
const (
	HeaderRequestID   = "request_id"
	HeaderTraceparent = "traceparent"
	HeaderReplyTo     = "reply_to"
)

// Direction tells whether a command moves a saga forward or undoes a step.
type Direction string

// Saga directions.
const (
	Forward    Direction = "forward"
	Compensate Direction = "compensate"
)

// Envelope wraps every Kafka message.
type Envelope struct {
	MessageID uuid.UUID `json:"message_id"`
	Type      string    `json:"type"`
	Version   int       `json:"version"`
	SagaID    uuid.UUID `json:"saga_id,omitzero"`
	Step      int       `json:"step,omitempty"`
	Direction Direction `json:"direction,omitempty"`
	// CausationID is the message_id of the command a reply answers. It lets the
	// orchestrator drop replies to commands it no longer waits for.
	CausationID uuid.UUID       `json:"causation_id,omitzero"`
	OccurredAt  time.Time       `json:"occurred_at"`
	Payload     json.RawMessage `json:"payload"`
}

// Payload is a message body that knows its own type name.
type Payload interface{ MessageType() string }

// NewEnvelope wraps p with a fresh message ID.
func NewEnvelope(p Payload, now time.Time) (Envelope, error) {
	body, err := json.Marshal(p)
	if err != nil {
		return Envelope{}, fmt.Errorf("encode %s: %w", p.MessageType(), err)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Envelope{}, fmt.Errorf("new message id: %w", err)
	}
	return Envelope{MessageID: id, Type: p.MessageType(), Version: Version, OccurredAt: now.UTC(), Payload: body}, nil
}

// Reply wraps p as the answer to command e.
func (e Envelope) Reply(p Payload, now time.Time) (Envelope, error) {
	r, err := NewEnvelope(p, now)
	if err != nil {
		return r, err
	}
	r.SagaID, r.Step, r.Direction, r.CausationID = e.SagaID, e.Step, e.Direction, e.MessageID
	return r, nil
}

// Decode unmarshals the payload of e into T, checking the type and version.
func Decode[T Payload](e Envelope) (T, error) {
	var p T
	if e.Type != p.MessageType() {
		return p, fmt.Errorf("decode %s: message is a %s", p.MessageType(), e.Type)
	}
	if e.Version != Version {
		return p, fmt.Errorf("decode %s: unsupported version %d", e.Type, e.Version)
	}
	if err := json.Unmarshal(e.Payload, &p); err != nil {
		return p, fmt.Errorf("decode %s: %w", e.Type, err)
	}
	return p, nil
}

func decodeFailure(e Envelope) (Failure, error) {
	var f Failure
	if err := json.Unmarshal(e.Payload, &f); err != nil {
		return f, fmt.Errorf("decode %s: %w", e.Type, err)
	}
	return f, nil
}
