// Command container-service owns the container catalog and is the only service
// that talks to Docker.
package main

import (
	"context"
	"errors"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	"github.com/frozenlake208/container-management-system/internal/container/adapters/docker"
	grpcadapter "github.com/frozenlake208/container-management-system/internal/container/adapters/grpc"
	"github.com/frozenlake208/container-management-system/internal/container/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/container/app"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/observability"
	"github.com/frozenlake208/container-management-system/pkg/service"
)

type settings struct {
	config.Postgres
	config.Kafka
	GRPCAddr          string        `env:"GRPC_ADDR" envDefault:":9003"`
	Network           string        `env:"WORKLOAD_NETWORK" envDefault:"cms-workloads"`
	PortBindIP        string        `env:"WORKLOAD_BIND_IP" envDefault:"0.0.0.0"`
	ReconcileInterval time.Duration `env:"RECONCILE_INTERVAL" envDefault:"60s"`
	StatsInterval     time.Duration `env:"STATS_INTERVAL" envDefault:"5s"`
	PullTimeout       time.Duration `env:"PULL_TIMEOUT" envDefault:"290s"` // just under the saga's 300 s step timeout
}

func (s settings) Validate() error {
	if s.ReconcileInterval <= 0 || s.StatsInterval <= 0 || s.PullTimeout <= 0 {
		return errors.New("intervals and timeouts must be positive")
	}
	return nil
}

func main() { service.Main("container-service", setup) }

func setup(ctx context.Context, a *service.App) error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	db, err := a.Database(ctx, cfg.Postgres, "containers")
	if err != nil {
		return err
	}
	engine, err := docker.New(cfg.Network, cfg.PortBindIP)
	if err != nil {
		return err
	}
	a.Closer("docker", engine.Close)
	a.Health.AddCheck("docker", engine.Ping)
	if err := engine.EnsureNetwork(ctx); err != nil {
		return err
	}
	if err := a.Outbox(ctx, db, cfg.Kafka); err != nil {
		return err
	}
	store := pg.New(db)
	a.Metrics.MustRegister(observability.NewQueryCollector("cms_container_state",
		"1 for the state a container is in, 0 for the others.", []string{"container_id", "owner", "state"}, a.Log, store.StateSamples))
	svc := app.New(store, engine, a.Log, app.Config{
		PullTimeout: cfg.PullTimeout, StopTimeout: 10 * time.Second, StatsInterval: cfg.StatsInterval, StatsWorkers: 32,
	}, newDriftMetrics(a.Metrics))

	a.GRPC(cfg.GRPCAddr, func(s *grpc.Server) { grpcadapter.Register(s, svc) })
	a.Go("docker events", svc.WatchDocker)
	a.Every("stats", cfg.StatsInterval, svc.SampleAll)
	a.Every("reconciler", cfg.ReconcileInterval, svc.Reconcile)
	return a.Consume(cfg.Kafka, svc.HandleCommand, contracts.TopicContainerCommands)
}

type driftMetrics struct {
	detected *prometheus.CounterVec
	current  *prometheus.GaugeVec
}

func newDriftMetrics(reg prometheus.Registerer) driftMetrics {
	m := driftMetrics{
		prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cms_drift_detected_total", Help: "Differences found between catalog and Docker."}, []string{"kind"}),
		prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "cms_drift_containers", Help: "Containers drifting now."}, []string{"kind"}),
	}
	reg.MustRegister(m.detected, m.current)
	for _, k := range app.DriftKinds {
		m.detected.WithLabelValues(k)
	}
	return m
}

func (m driftMetrics) DriftDetected(kind string) { m.detected.WithLabelValues(kind).Inc() }
func (m driftMetrics) DriftCurrent(counts map[string]int) {
	for k, n := range counts {
		m.current.WithLabelValues(k).Set(float64(n))
	}
}
