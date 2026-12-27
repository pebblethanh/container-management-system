// Package kafkax wraps franz-go with the delivery rules every service follows:
// at-least-once consumption, order per key, bounded retries and dead letters.
package kafkax

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/outbox"
)

// Producer publishes outbox records with acks=all and idempotence.
type Producer struct{ cl *kgo.Client }

// NewProducer connects to the brokers lazily.
func NewProducer(cfg config.Kafka) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(0),
		kgo.RecordDeliveryTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Producer{cl}, nil
}

// Publish implements outbox.Publisher.
func (p *Producer) Publish(ctx context.Context, records []outbox.Record) []error {
	recs := make([]*kgo.Record, len(records))
	index := make(map[*kgo.Record]int, len(records))
	for i, r := range records {
		recs[i] = &kgo.Record{Topic: r.Topic, Key: []byte(r.Key), Value: r.Value}
		for k, v := range r.Headers {
			recs[i].Headers = append(recs[i].Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		index[recs[i]] = i
	}
	errs := make([]error, len(records))
	for _, res := range p.cl.ProduceSync(ctx, recs...) { // results arrive in completion order
		errs[index[res.Record]] = res.Err
	}
	return errs
}

// Ping reports whether a broker answers.
func (p *Producer) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

// Close flushes and disconnects.
func (p *Producer) Close() { p.cl.Close() }

// EnsureTopics creates every contract topic and its dead-letter topic when
// missing, waiting up to a minute for the brokers.
func (p *Producer) EnsureTopics(ctx context.Context, cfg config.Kafka) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	names := make([]string, 0, 2*len(contracts.Topics))
	for _, t := range contracts.Topics {
		names = append(names, t, t+contracts.DLQSuffix)
	}
	adm := kadm.NewClient(p.cl)
	for {
		err := createTopics(ctx, adm, cfg, names)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("create topics: %w", err)
		case <-time.After(time.Second):
		}
	}
}

func createTopics(ctx context.Context, adm *kadm.Client, cfg config.Kafka, names []string) error {
	res, err := adm.CreateTopics(ctx, cfg.Partitions, cfg.ReplicationFactor, nil, names...)
	if err != nil {
		return err
	}
	for _, r := range res {
		if r.Err != nil && !errors.Is(r.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("%s: %w", r.Topic, r.Err)
		}
	}
	return nil
}
