// Command orchestrator runs the sagas that create and delete containers.
package main

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	grpcadapter "github.com/frozenlake208/container-management-system/internal/orchestrator/adapters/grpc"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/app"
	"github.com/frozenlake208/container-management-system/internal/orchestrator/domain"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
	"github.com/frozenlake208/container-management-system/pkg/service"
)

type settings struct {
	config.Postgres
	config.Kafka
	GRPCAddr     string        `env:"GRPC_ADDR" envDefault:":9002"`
	StepTimeout  time.Duration `env:"STEP_TIMEOUT" envDefault:"30s"`
	PullTimeout  time.Duration `env:"PULL_TIMEOUT" envDefault:"300s"`
	ScanInterval time.Duration `env:"SCAN_INTERVAL" envDefault:"1s"`
}

func (s settings) Validate() error {
	if s.StepTimeout <= 0 || s.PullTimeout <= 0 || s.ScanInterval <= 0 {
		return errors.New("STEP_TIMEOUT, PULL_TIMEOUT and SCAN_INTERVAL must be positive")
	}
	return nil
}

func main() { service.Main("orchestrator", setup) }

func setup(ctx context.Context, a *service.App) error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	db, err := a.Database(ctx, cfg.Postgres, "orchestrator")
	if err != nil {
		return err
	}
	if err := a.Outbox(ctx, db, cfg.Kafka); err != nil {
		return err
	}
	store := pg.New(db)
	a.Metrics.MustRegister(
		observability.NewQueryCollector("saga_in_flight", "Unfinished sagas.", []string{"type"}, a.Log, store.InFlight),
		observability.NewQueryCollector("saga_needs_attention", "Sagas whose compensation gave up.", []string{"type"}, a.Log, store.NeedAttention),
	)
	svc := app.New(store, domain.NewEngine(domain.Timeouts{Step: cfg.StepTimeout, Pull: cfg.PullTimeout}), a.Log, newMetrics(a.Metrics))
	a.GRPC(cfg.GRPCAddr, func(s *grpc.Server) { grpcadapter.Register(s, svc) })
	if err := a.Consume(cfg.Kafka, svc.HandleReply, contracts.TopicQuotaReplies, contracts.TopicContainerReplies); err != nil {
		return err
	}
	a.Every("deadline scanner", cfg.ScanInterval, svc.Scan)
	a.Every("idempotency key cleanup", time.Hour, svc.PurgeKeys)
	return nil
}

type metrics struct {
	started, finished *prometheus.CounterVec
	duration          *prometheus.HistogramVec
}

func newMetrics(reg prometheus.Registerer) *metrics {
	labels := []string{"type", "outcome"}
	m := &metrics{
		started:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "saga_started_total", Help: "Requests to start a saga; duplicate means an Idempotency-Key matched."}, labels),
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "saga_finished_total", Help: "Sagas that reached a final status."}, labels),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "saga_duration_seconds", Help: "Time from start to final status.", Buckets: observability.LatencyBuckets}, labels),
	}
	reg.MustRegister(m.started, m.finished, m.duration)
	// increase() misses the first event of a series that did not exist before it.
	for _, t := range domain.Types {
		for _, o := range []domain.Status{domain.Completed, domain.Compensated, domain.NeedsAttention} {
			m.finished.WithLabelValues(string(t), string(o))
		}
		m.started.WithLabelValues(string(t), "accepted")
	}
	return m
}

// Started implements app.Metrics.
func (m *metrics) Started(t domain.Type, outcome string) {
	m.started.WithLabelValues(string(t), outcome).Inc()
}

// Finished implements app.Metrics.
func (m *metrics) Finished(t domain.Type, outcome string, took time.Duration) {
	m.finished.WithLabelValues(string(t), outcome).Inc()
	m.duration.WithLabelValues(string(t), outcome).Observe(took.Seconds())
}
