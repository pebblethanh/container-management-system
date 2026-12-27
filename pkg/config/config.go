// Package config loads 12-factor configuration from environment variables.
package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
)

// Common is embedded in every service's configuration.
type Common struct {
	Env             string        `env:"ENV" envDefault:"local"`
	LogLevel        string        `env:"LOG_LEVEL" envDefault:"info"`
	AdminAddr       string        `env:"ADMIN_ADDR" envDefault:":9100"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"20s"`
	OTelEndpoint    string        `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
}

// Postgres configures a service's own database.
type Postgres struct {
	DatabaseURL string `env:"DATABASE_URL,required"`
	MaxConns    int32  `env:"DB_MAX_CONNS" envDefault:"20"`
}

// Kafka configures the broker connection.
type Kafka struct {
	Brokers           []string `env:"KAFKA_BROKERS" envDefault:"localhost:29092"`
	Partitions        int32    `env:"KAFKA_PARTITIONS" envDefault:"6"`
	ReplicationFactor int16    `env:"KAFKA_REPLICATION_FACTOR" envDefault:"1"`
	Concurrency       int      `env:"KAFKA_CONCURRENCY" envDefault:"64"`
}

// Validator is implemented by configurations with rules beyond parsing.
type Validator interface{ Validate() error }

// Load parses the environment into T and validates it.
func Load[T any]() (T, error) {
	cfg, err := env.ParseAs[T]()
	if err != nil {
		return cfg, fmt.Errorf("parse environment: %w", err)
	}
	if v, ok := any(cfg).(Validator); ok {
		if err := v.Validate(); err != nil {
			return cfg, fmt.Errorf("validate configuration: %w", err)
		}
	}
	return cfg, nil
}
