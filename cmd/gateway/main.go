// Command gateway serves the public REST API.
package main

import (
	"context"
	"errors"
	"time"

	"github.com/frozenlake208/container-management-system/internal/gateway"
	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/service"
)

type settings struct {
	HTTPAddr      string        `env:"HTTP_ADDR" envDefault:":8080"`
	Users         string        `env:"USER_SERVICE_ADDR" envDefault:"localhost:9001"`
	Orchestrator  string        `env:"ORCHESTRATOR_ADDR" envDefault:"localhost:9002"`
	Containers    string        `env:"CONTAINER_SERVICE_ADDR" envDefault:"localhost:9003"`
	Monitor       string        `env:"MONITOR_SERVICE_ADDR" envDefault:"localhost:9004"`
	RateLimitRPS  float64       `env:"RATE_LIMIT_RPS" envDefault:"20"`
	RateBurst     int           `env:"RATE_LIMIT_BURST" envDefault:"40"`
	AuthCacheTTL  time.Duration `env:"AUTH_CACHE_TTL" envDefault:"60s"`
	LogsHeartbeat time.Duration `env:"LOGS_HEARTBEAT" envDefault:"15s"`
}

func (s settings) Validate() error {
	if s.RateLimitRPS <= 0 || s.RateBurst < 1 {
		return errors.New("RATE_LIMIT_RPS and RATE_LIMIT_BURST must be positive")
	}
	if s.LogsHeartbeat <= 0 {
		return errors.New("LOGS_HEARTBEAT must be positive")
	}
	return nil
}

func main() { service.Main("gateway", setup) }

func setup(_ context.Context, a *service.App) error {
	cfg, err := config.Load[settings]()
	if err != nil {
		return err
	}
	var b gateway.Backends
	if b.Users, err = a.Dial("user-service", cfg.Users); err != nil {
		return err
	}
	if b.Orchestrator, err = a.Dial("orchestrator", cfg.Orchestrator); err != nil {
		return err
	}
	if b.Containers, err = a.Dial("container-service", cfg.Containers); err != nil {
		return err
	}
	if b.Monitor, err = a.Dial("monitor-service", cfg.Monitor); err != nil {
		return err
	}
	a.HTTP("http", cfg.HTTPAddr, gateway.New(gateway.Config{
		RateLimit: cfg.RateLimitRPS, RateBurst: cfg.RateBurst, AuthTTL: cfg.AuthCacheTTL, Heartbeat: cfg.LogsHeartbeat,
	}, b, a.Health, a.Log, a.Metrics))
	return nil
}
