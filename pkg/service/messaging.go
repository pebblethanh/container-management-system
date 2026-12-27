package service

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/frozenlake208/container-management-system/migrations"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/grpcx"
	"github.com/frozenlake208/container-management-system/pkg/idempotency"
	"github.com/frozenlake208/container-management-system/pkg/kafkax"
	"github.com/frozenlake208/container-management-system/pkg/outbox"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

// Database opens and migrates the service's database.
func (a *App) Database(ctx context.Context, cfg config.Postgres, name string) (*pgxpool.Pool, error) {
	db, err := pgutil.Open(ctx, cfg.DatabaseURL, cfg.MaxConns, migrations.FS, name)
	if err != nil {
		return nil, err
	}
	a.Closer("postgres", db.Close)
	a.Health.AddCheck("postgres", db.Ping)
	return db, nil
}

// Outbox starts the relay that publishes what handlers store. Register it
// before anything that writes to the outbox, so it flushes last.
func (a *App) Outbox(ctx context.Context, db *pgxpool.Pool, cfg config.Kafka) error {
	prod, err := kafkax.NewProducer(cfg)
	if err != nil {
		return err
	}
	if err := prod.EnsureTopics(ctx, cfg); err != nil {
		prod.Close()
		return err
	}
	a.Closer("kafka producer", prod.Close)
	a.Health.AddCheck("kafka", prod.Ping)
	relay := outbox.NewRelay(db, prod, a.Name, a.Log, a.Metrics)
	a.Go("outbox relay", relay.Run)
	a.Every("message cleanup", time.Hour, func(ctx context.Context) error {
		if err := relay.Purge(ctx); err != nil {
			return err
		}
		return idempotency.Purge(ctx, db)
	})
	return nil
}

// Consume handles topics as the consumer group named after the service.
func (a *App) Consume(cfg config.Kafka, handle kafkax.Handler, topics ...string) error {
	c, err := kafkax.NewConsumer(kafkax.ConsumerConfig{
		Kafka: cfg, Group: a.Name, Topics: topics, Handle: handle, IsOutage: pgutil.IsUnavailable,
	}, a.Log, a.Metrics)
	if err != nil {
		return err
	}
	a.Go("kafka consumer", c.Run)
	return nil
}

// GRPC serves the services that register adds.
func (a *App) GRPC(addr string, register func(*grpc.Server)) {
	srv := grpcx.NewServer(a.Name, a.Log, a.Metrics)
	register(srv)
	a.Go("grpc server", func(ctx context.Context) error { return grpcx.Serve(ctx, srv, addr) })
}

// Dial connects to another service and makes readiness depend on it.
func (a *App) Dial(name, addr string) (*grpc.ClientConn, error) {
	conn, err := grpcx.Dial(addr)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", name, err)
	}
	a.Closer(name+" connection", func() { _ = conn.Close() })
	a.Health.AddCheck(name, grpcx.HealthCheck(conn))
	return conn, nil
}
