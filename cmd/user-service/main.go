// Command user-service manages users, API keys and quotas.
package main

import (
	"context"

	"google.golang.org/grpc"

	grpcadapter "github.com/frozenlake208/container-management-system/internal/user/adapters/grpc"
	"github.com/frozenlake208/container-management-system/internal/user/adapters/pg"
	"github.com/frozenlake208/container-management-system/internal/user/app"
	"github.com/frozenlake208/container-management-system/internal/user/domain"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
	"github.com/frozenlake208/container-management-system/pkg/service"
)

type settings struct {
	config.Postgres
	config.Kafka
	GRPCAddr       string `env:"GRPC_ADDR" envDefault:":9001"`
	BootstrapEmail string `env:"BOOTSTRAP_OPERATOR_EMAIL"`
	BootstrapKey   string `env:"BOOTSTRAP_OPERATOR_API_KEY"`
	MaxContainers  int    `env:"DEFAULT_MAX_CONTAINERS" envDefault:"10"`
	MaxCPUMillis   int    `env:"DEFAULT_MAX_CPU_MILLIS" envDefault:"4000"`
	MaxMemoryMiB   int    `env:"DEFAULT_MAX_MEMORY_MIB" envDefault:"4096"`
}

func (s settings) quota() domain.Quota {
	return domain.Quota{MaxContainers: s.MaxContainers, MaxCPUMillis: s.MaxCPUMillis, MaxMemoryMiB: s.MaxMemoryMiB}
}

func (s settings) Validate() error { return s.quota().Validate() }

func main() { service.Main("user-service", setup) }

func setup(ctx context.Context, a *service.App) error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	db, err := a.Database(ctx, cfg.Postgres, "users")
	if err != nil {
		return err
	}
	if err := a.Outbox(ctx, db, cfg.Kafka); err != nil {
		return err
	}
	svc := app.New(pg.New(db), a.Log, cfg.quota())
	if err := svc.Bootstrap(ctx, cfg.BootstrapEmail, cfg.BootstrapKey); err != nil {
		return err
	}
	a.GRPC(cfg.GRPCAddr, func(s *grpc.Server) { grpcadapter.Register(s, svc) })
	return a.Consume(cfg.Kafka, svc.HandleCommand, contracts.TopicQuotaCommands)
}
