package config

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type testConfig struct {
	Common
	Postgres
	Kafka
	Interval time.Duration `env:"INTERVAL" envDefault:"15s"`
}

func (c testConfig) Validate() error {
	if c.Interval <= 0 {
		return errors.New("INTERVAL must be positive")
	}
	return nil
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{"defaults", map[string]string{"DATABASE_URL": "postgres://x"}, ""},
		{"missing required", nil, "DATABASE_URL"},
		{"bad duration", map[string]string{"DATABASE_URL": "x", "INTERVAL": "soon"}, "parse environment"},
		{"fails validation", map[string]string{"DATABASE_URL": "x", "INTERVAL": "-1s"}, "must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}
			cfg, err := Load[testConfig]()
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, 20*time.Second, cfg.ShutdownTimeout)
			require.Equal(t, []string{"localhost:29092"}, cfg.Brokers)
			require.Equal(t, int32(6), cfg.Partitions)
		})
	}
}
