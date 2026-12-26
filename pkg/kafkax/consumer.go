package kafkax

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

const (
	maxAttempts  = 5
	drainTimeout = 15 * time.Second // leaves the rest of the 20 s budget for the outbox
	commitEvery  = 100 * time.Millisecond
	maxQueued    = 1000
)

// Handler processes one message. It must be idempotent and must commit its own
// database transaction before returning nil.
type Handler func(ctx context.Context, e contracts.Envelope) error

// Consumer is a consumer-group member. Messages with the same key are handled
// one at a time, in order; different keys run in parallel, so one slow image
// pull does not hold up the other containers on its partition. An offset is
// committed only when every earlier message on the partition is finished.
type Consumer struct {
	cl      *kgo.Client
	log     *slog.Logger
	handle  Handler
	outage  func(error) bool
	metrics *consumerMetrics

	slots   chan struct{} // bounds running handlers
	queued  chan struct{} // bounds fetched, unfinished records
	running sync.WaitGroup
	stop    context.Context // cancelled when no new record may start
	halt    context.CancelFunc

	mu    sync.Mutex
	parts map[topicPartition]*partition
}

type topicPartition struct {
	topic     string
	partition int32
}

type partition struct {
	*tracker
	keys    map[string][]*kgo.Record
	revoked bool
	active  sync.WaitGroup
}

type consumerMetrics struct {
	consumed *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// ConsumerConfig configures NewConsumer.
type ConsumerConfig struct {
	Kafka  config.Kafka
	Group  string
	Topics []string
	Handle Handler
	// IsOutage recognises errors caused by a dependency being down. They are
	// retried without limit: the message is fine, so it must not be dead-lettered.
	IsOutage func(error) bool
}

// NewConsumer joins the group when Run is called.
func NewConsumer(cfg ConsumerConfig, log *slog.Logger, reg prometheus.Registerer) (*Consumer, error) {
	c := &Consumer{
		log: log, handle: cfg.Handle, outage: cfg.IsOutage,
		slots:  make(chan struct{}, cfg.Kafka.Concurrency),
		queued: make(chan struct{}, maxQueued),
		parts:  map[topicPartition]*partition{},
		metrics: &consumerMetrics{
			consumed: prometheus.NewCounterVec(prometheus.CounterOpts{
				Name: "kafka_messages_consumed_total", Help: "Messages handled, by outcome.",
			}, []string{"topic", "type", "outcome"}),
			duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
				Name: "kafka_handle_duration_seconds", Help: "Time to handle a message, retries included.",
				Buckets: observability.LatencyBuckets,
			}, []string{"topic", "type", "outcome"}),
		},
	}
	if c.outage == nil {
		c.outage = func(error) bool { return false }
	}
	var err error
	if c.cl, err = kgo.NewClient(
		kgo.SeedBrokers(cfg.Kafka.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(10*time.Second),
		kgo.HeartbeatInterval(2*time.Second),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) { c.release(ctx, m, true) }),
		kgo.OnPartitionsLost(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) { c.release(ctx, m, false) }),
	); err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	reg.MustRegister(c.metrics.consumed, c.metrics.duration)
	return c, nil
}

// Run consumes until ctx is cancelled, then finishes running handlers, commits
// and leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	c.stop, c.halt = context.WithCancel(ctx)
	defer c.halt()
	// Handlers outlive ctx so in-flight work can finish.
	work, kill := context.WithCancel(context.WithoutCancel(ctx))
	defer kill()

	committer := make(chan struct{})
	go func() {
		defer close(committer)
		c.commitLoop(ctx)
	}()
	for ctx.Err() == nil {
		fetches := c.cl.PollRecords(ctx, 500)
		fetches.EachError(func(t string, p int32, err error) {
			if ctx.Err() == nil {
				c.log.WarnContext(ctx, "kafka fetch failed", "topic", t, "partition", p, "error", err)
				sleep(ctx, time.Second)
			}
		})
		fetches.EachRecord(func(r *kgo.Record) {
			select {
			case c.queued <- struct{}{}:
				c.enqueue(work, r)
			case <-ctx.Done():
			}
		})
	}
	<-committer
	done := make(chan struct{})
	go func() { c.running.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(drainTimeout):
		c.log.WarnContext(ctx, "handlers still running at shutdown; their messages will be redelivered")
		kill()
		<-done
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	c.commit(cctx)
	c.cl.Close()
	return nil
}

func (c *Consumer) enqueue(ctx context.Context, r *kgo.Record) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tp := topicPartition{r.Topic, r.Partition}
	p := c.parts[tp]
	if p == nil {
		p = &partition{tracker: newTracker(), keys: map[string][]*kgo.Record{}}
		c.parts[tp] = p
	}
	p.add(r.Offset)
	key := string(r.Key)
	q, busy := p.keys[key]
	p.keys[key] = append(q, r)
	if !busy {
		c.running.Add(1)
		p.active.Add(1)
		go c.drainKey(ctx, p, key)
	}
}

// drainKey handles one key's records in order and exits when none are left.
func (c *Consumer) drainKey(ctx context.Context, p *partition, key string) {
	defer c.running.Done()
	defer p.active.Done()
	for {
		c.mu.Lock()
		q := p.keys[key]
		if len(q) == 0 {
			delete(p.keys, key)
			c.mu.Unlock()
			return
		}
		r := q[0]
		p.keys[key] = q[1:]
		skip := p.revoked
		c.mu.Unlock()

		finished := false
		if !skip {
			select {
			case <-c.stop.Done():
			case c.slots <- struct{}{}:
				finished = c.process(ctx, r)
				<-c.slots
			}
		}
		<-c.queued
		if !finished {
			// Unfinished records block the commit offset, so they are redelivered.
			c.mu.Lock()
			for range p.keys[key] {
				<-c.queued
			}
			delete(p.keys, key)
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		p.finish(r.Offset)
		c.mu.Unlock()
	}
}

// process handles r with retries and reports whether it is finished: handled
// or dead-lettered.
func (c *Consumer) process(ctx context.Context, r *kgo.Record) bool {
	start := time.Now()
	headers := propagation.MapCarrier{}
	for _, h := range r.Headers {
		headers[h.Key] = string(h.Value)
	}
	ctx = otel.GetTextMapPropagator().Extract(ctx, headers)
	ctx = observability.WithRequestID(ctx, headers[contracts.HeaderRequestID])

	var e contracts.Envelope
	err := json.Unmarshal(r.Value, &e)
	kind, attempts := "undecodable", 1
	if err == nil && (e.MessageID == uuid.Nil || e.Type == "") {
		err = errors.New("envelope has no message_id or type")
	}
	if err == nil {
		kind = e.Type
		if e.SagaID != uuid.Nil {
			ctx = observability.WithSagaID(ctx, e.SagaID.String())
		}
		var span trace.Span
		ctx, span = otel.Tracer("kafkax").Start(ctx, "consume "+e.Type, trace.WithSpanKind(trace.SpanKindConsumer))
		defer span.End()
		attempts, err = c.attempt(ctx, e)
	}
	outcome := "ok"
	if err != nil {
		if c.stopping(ctx) {
			return false
		}
		outcome = "dead_letter"
		c.log.ErrorContext(ctx, "message dead-lettered", "topic", r.Topic, "type", kind, "attempts", attempts, "error", err)
		if !c.deadLetter(ctx, r, attempts, err) {
			return false
		}
	}
	c.metrics.consumed.WithLabelValues(r.Topic, kind, outcome).Inc()
	c.metrics.duration.WithLabelValues(r.Topic, kind, outcome).Observe(time.Since(start).Seconds())
	return true
}

func (c *Consumer) stopping(ctx context.Context) bool { return c.stop.Err() != nil || ctx.Err() != nil }

func (c *Consumer) attempt(ctx context.Context, e contracts.Envelope) (attempts int, err error) {
	backoff := 100 * time.Millisecond
	for attempts = 1; ; {
		if err = c.handle(ctx, e); err == nil {
			return attempts, nil
		}
		if c.stopping(ctx) {
			return attempts, err
		}
		if c.outage(err) {
			c.log.WarnContext(ctx, "dependency unavailable; holding message", "type", e.Type, "error", err)
		} else {
			if attempts == maxAttempts {
				return attempts, err
			}
			c.log.WarnContext(ctx, "message handling failed", "type", e.Type, "attempt", attempts, "error", err)
			attempts++
		}
		sleep(c.stop, backoff)
		backoff = min(2*backoff, 2*time.Second)
	}
}

// deadLetter publishes r to <topic>.dlq, retrying until it succeeds or the
// consumer stops: dropping the message would lose it.
func (c *Consumer) deadLetter(ctx context.Context, r *kgo.Record, attempts int, cause error) bool {
	d := &kgo.Record{Topic: r.Topic + contracts.DLQSuffix, Key: r.Key, Value: r.Value, Headers: append(r.Headers[:len(r.Headers):len(r.Headers)],
		kgo.RecordHeader{Key: "error", Value: []byte(cause.Error())},
		kgo.RecordHeader{Key: "attempts", Value: []byte(strconv.Itoa(attempts))},
		kgo.RecordHeader{Key: "original_topic", Value: []byte(r.Topic)},
		kgo.RecordHeader{Key: "original_partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
		kgo.RecordHeader{Key: "original_offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
	)}
	for !c.stopping(ctx) {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		err := c.cl.ProduceSync(pctx, d).FirstErr()
		cancel()
		if err == nil {
			return true
		}
		c.log.WarnContext(ctx, "dead-letter publish failed; will retry", "error", err)
		sleep(c.stop, time.Second)
	}
	return false
}

func (c *Consumer) commitLoop(ctx context.Context) {
	t := time.NewTicker(commitEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.commit(ctx)
		}
	}
}

func (c *Consumer) commit(ctx context.Context) {
	offsets := map[string]map[int32]kgo.EpochOffset{}
	c.mu.Lock()
	for tp, p := range c.parts {
		if p.dirty {
			if offsets[tp.topic] == nil {
				offsets[tp.topic] = map[int32]kgo.EpochOffset{}
			}
			offsets[tp.topic][tp.partition] = kgo.EpochOffset{Epoch: -1, Offset: p.next}
			p.dirty = false
		}
	}
	c.mu.Unlock()
	if len(offsets) == 0 {
		return
	}
	var failed error
	c.cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsgCommitRequest, res *kmsgCommitResponse, err error) {
		failed = commitError(res, err)
	})
	if failed != nil && ctx.Err() == nil {
		// Not fatal: a later commit covers these offsets, and handlers are idempotent.
		c.log.WarnContext(ctx, "offset commit failed", "error", failed)
		c.mu.Lock()
		for t, ps := range offsets {
			for n := range ps {
				if p := c.parts[topicPartition{t, n}]; p != nil {
					p.dirty = true
				}
			}
		}
		c.mu.Unlock()
	}
}

// release gives up partitions: records not yet started are left for the next
// owner, running handlers get a moment to finish.
func (c *Consumer) release(ctx context.Context, revoked map[string][]int32, commit bool) {
	var gone []*partition
	c.mu.Lock()
	for t, ps := range revoked {
		for _, n := range ps {
			if p := c.parts[topicPartition{t, n}]; p != nil {
				p.revoked = true
				gone = append(gone, p)
			}
		}
	}
	c.mu.Unlock()
	done := make(chan struct{})
	go func() {
		for _, p := range gone {
			p.active.Wait()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
	if commit && len(gone) > 0 {
		c.commit(ctx)
	}
	c.mu.Lock()
	for t, ps := range revoked {
		for _, n := range ps {
			delete(c.parts, topicPartition{t, n})
		}
	}
	c.mu.Unlock()
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
