// Command monitor-service probes containers and reports uptime against SLAs.
package main

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"

	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/containers"
	grpcadapter "github.com/frozenlake208/container-management-system/internal/monitor/adapters/grpc"
	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/httpprobe"
	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/metrics"
	"github.com/frozenlake208/container-management-system/internal/monitor/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/monitor/app"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/service"
)

type settings struct {
	config.Postgres
	config.Kafka
	GRPCAddr      string        `env:"GRPC_ADDR" envDefault:":9004"`
	Containers    string        `env:"CONTAINER_SERVICE_ADDR" envDefault:"localhost:9003"`
	ProbeInterval time.Duration `env:"PROBE_INTERVAL" envDefault:"15s"`
	ProbeTimeout  time.Duration `env:"PROBE_TIMEOUT" envDefault:"2s"`
	StatsInterval time.Duration `env:"STATS_INTERVAL" envDefault:"15s"`
	SLAInterval   time.Duration `env:"SLA_INTERVAL" envDefault:"30s"`
}

func (s settings) Validate() error {
	if s.ProbeInterval < time.Second || s.ProbeTimeout <= 0 || s.ProbeTimeout > s.ProbeInterval/3 {
		return errors.New("PROBE_INTERVAL must be at least 1s and PROBE_TIMEOUT at most a third of it")
	}
	if s.StatsInterval <= 0 || s.SLAInterval <= 0 {
		return errors.New("STATS_INTERVAL and SLA_INTERVAL must be positive")
	}
	return nil
}

func main() { service.Main("monitor-service", setup) }

func setup(ctx context.Context, a *service.App) error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	db, err := a.Database(ctx, cfg.Postgres, "monitor")
	if err != nil {
		return err
	}
	// The monitor publishes nothing, but this also creates the topics and cleans
	// up the shared message tables.
	if err := a.Outbox(ctx, db, cfg.Kafka); err != nil {
		return err
	}
	conn, err := a.Dial("container-service", cfg.Containers)
	if err != nil {
		return err
	}
	svc := app.New(pg.New(db), httpprobe.New(), containers.New(conn), a.Log, metrics.New(a.Metrics),
		app.Config{Interval: cfg.ProbeInterval, ProbeTimeout: cfg.ProbeTimeout})
	a.GRPC(cfg.GRPCAddr, func(s *grpc.Server) { grpcadapter.Register(s, svc) })
	if err := a.Consume(cfg.Kafka, svc.HandleEvent, contracts.TopicContainerEvents); err != nil {
		return err
	}
	a.Go("prober", svc.RunProbes)
	a.Every("container stats", cfg.StatsInterval, svc.RefreshStats)
	a.Every("SLA gauges", cfg.SLAInterval, svc.RefreshSLA)
	a.Every("daily totals", 10*time.Minute, svc.Rollup)
	return nil
}
