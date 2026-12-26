//go:build integration

// Package testutil starts real dependencies for integration tests. Containers
// are shared by a package's tests and removed when the test process ends.
package testutil

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/frozenlake208/container-management-system/migrations"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/pgutil"
)

// Logger returns a logger that discards everything unless tests run with -v.
func Logger(t *testing.T) *slog.Logger {
	t.Helper()
	if testing.Verbose() {
		return slog.New(slog.NewTextHandler(t.Output(), &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

var postgresAddr = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "postgres:17-alpine", ExposedPorts: []string{"5432/tcp"},
			Env:        map[string]string{"POSTGRES_PASSWORD": "test"},
			Cmd:        []string{"postgres", "-c", "fsync=off", "-c", "max_connections=300"},
			WaitingFor: wait.ForLog("ready to accept connections").WithOccurrence(2).WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	if err != nil {
		return "", err
	}
	return c.PortEndpoint(ctx, "5432/tcp", "")
})

// DatabaseURL creates an empty database and returns its URL.
func DatabaseURL(t *testing.T) string {
	t.Helper()
	addr, err := postgresAddr()
	require.NoError(t, err)
	admin, err := pgx.Connect(t.Context(), fmt.Sprintf("postgres://postgres:test@%s/postgres", addr))
	require.NoError(t, err)
	defer func() { _ = admin.Close(context.Background()) }()
	name := "t" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = admin.Exec(t.Context(), "CREATE DATABASE "+name)
	require.NoError(t, err)
	return fmt.Sprintf("postgres://postgres:test@%s/%s", addr, name)
}

// Database returns a fresh database with the schema of the given service.
func Database(t *testing.T, schema string) *pgxpool.Pool {
	t.Helper()
	db, err := pgutil.Open(t.Context(), DatabaseURL(t), 30, migrations.FS, schema)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	return db
}

// Broker is a single-node Kafka.
type Broker struct {
	Config    config.Kafka
	Container testcontainers.Container
}

var broker = sync.OnceValues(func() (Broker, error) {
	ctx := context.Background()
	// Kafka tells clients which address to use, so the host port must be known
	// before it starts, and must survive a restart.
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return Broker{}, err
	}
	port := lis.Addr().(*net.TCPAddr).Port
	_ = lis.Close()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image: "apache/kafka:3.9.1", ExposedPorts: []string{"29092/tcp"},
			HostConfigModifier: func(h *container.HostConfig) {
				h.PortBindings = network.PortMap{network.MustParsePort("29092/tcp"): {{HostPort: fmt.Sprint(port)}}}
			},
			Env: map[string]string{
				"KAFKA_NODE_ID": "1", "KAFKA_PROCESS_ROLES": "broker,controller",
				"KAFKA_CONTROLLER_QUORUM_VOTERS": "1@localhost:9093", "KAFKA_CONTROLLER_LISTENER_NAMES": "CONTROLLER",
				"KAFKA_LISTENERS":                                "INTERNAL://:9092,CONTROLLER://:9093,HOST://:29092",
				"KAFKA_ADVERTISED_LISTENERS":                     fmt.Sprintf("INTERNAL://localhost:9092,HOST://localhost:%d", port),
				"KAFKA_LISTENER_SECURITY_PROTOCOL_MAP":           "INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,HOST:PLAINTEXT",
				"KAFKA_INTER_BROKER_LISTENER_NAME":               "INTERNAL",
				"KAFKA_AUTO_CREATE_TOPICS_ENABLE":                "false",
				"KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR":         "1",
				"KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR": "1",
				"KAFKA_TRANSACTION_STATE_LOG_MIN_ISR":            "1",
				"KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS":         "0",
				"KAFKA_HEAP_OPTS":                                "-Xms384m -Xmx384m",
			},
			WaitingFor: wait.ForLog("Kafka Server started").WithStartupTimeout(time.Minute),
		},
		Started: true,
	})
	return Broker{config.Kafka{
		Brokers: []string{fmt.Sprintf("localhost:%d", port)}, Partitions: 6, ReplicationFactor: 1, Concurrency: 64,
	}, c}, err
})

// Kafka returns the package's broker.
func Kafka(t *testing.T) Broker {
	t.Helper()
	b, err := broker()
	require.NoError(t, err)
	return b
}

// Go runs a component until the test ends or stop is called.
func Go(t *testing.T, run func(context.Context) error) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	stop = sync.OnceFunc(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("component failed: %v", err)
		}
	})
	t.Cleanup(stop)
	return stop
}
