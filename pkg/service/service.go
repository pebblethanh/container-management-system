// Package service runs a process: it starts components in order and stops them
// in reverse, one at a time, within a shared time budget (NFR-11).
package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/frozenlake208/container-management-system/pkg/config"
	"github.com/frozenlake208/container-management-system/pkg/observability"
)

// App collects a service's components while it is being wired.
type App struct {
	Name    string
	Log     *slog.Logger
	Metrics *prometheus.Registry
	Health  *observability.Health

	components []component
}

type component struct {
	name string
	run  func(context.Context) error
}

// Go registers a component. run must return soon after its context is
// cancelled. Components stop in reverse order of registration, so register
// what others depend on first: database, outbox relay, servers, consumers.
func (a *App) Go(name string, run func(context.Context) error) {
	a.components = append(a.components, component{name, run})
}

// Closer registers cleanup that runs once everything registered later has stopped.
func (a *App) Closer(name string, closeFn func()) {
	a.Go(name, func(ctx context.Context) error {
		<-ctx.Done()
		closeFn()
		return nil
	})
}

// Every runs fn at a fixed interval until shutdown. Errors are logged, not fatal.
func (a *App) Every(name string, interval time.Duration, fn func(context.Context) error) {
	a.Go(name, func(ctx context.Context) error {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				a.Log.ErrorContext(ctx, "periodic job failed", "job", name, "error", err)
			}
			select {
			case <-ctx.Done():
				return nil
			case <-t.C:
			}
		}
	})
}

// HTTP registers an HTTP server that drains connections on shutdown.
func (a *App) HTTP(name, addr string, h http.Handler) {
	a.Go(name, func(ctx context.Context) error {
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute}
		lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("listen on %s: %w", addr, err)
		}
		return serve(ctx, func() error { return srv.Serve(lis) }, func() {
			sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if srv.Shutdown(sctx) != nil {
				_ = srv.Close() // long-lived streams outlast the drain
			}
		})
	})
}

func serve(ctx context.Context, run func() error, stop func()) error {
	errc := make(chan error, 1)
	go func() { errc <- run() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		stop()
		if err := <-errc; err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

// Main is the whole of a service's main function.
func Main(name string, setup func(context.Context, *App) error) {
	common, err := config.Load[config.Common]()
	log := observability.NewLogger(os.Stdout, name, common.LogLevel)
	slog.SetDefault(log)
	if err != nil {
		log.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	if err := Run(ctx, name, common, log, setup); err != nil {
		log.Error("service failed", "error", err)
		os.Exit(1) //nolint:gocritic // the process is over; stop() has nothing left to release
	}
}

// Run wires and runs a service until ctx is cancelled or a component fails.
func Run(ctx context.Context, name string, common config.Common, log *slog.Logger,
	setup func(context.Context, *App) error,
) error {
	stopTracing, err := observability.SetupTracing(ctx, name, common.OTelEndpoint)
	if err != nil {
		return err
	}
	app := &App{Name: name, Log: log, Metrics: observability.NewRegistry(), Health: &observability.Health{}}
	app.Go("tracing", func(ctx context.Context) error {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		return stopTracing(sctx)
	})
	app.HTTP("admin", common.AdminAddr, observability.AdminHandler(app.Metrics, app.Health))
	if err := setup(ctx, app); err != nil {
		return fmt.Errorf("set up %s: %w", name, err)
	}
	return app.run(ctx, common.ShutdownTimeout)
}

type running struct {
	component
	cancel context.CancelFunc
	done   chan struct{}
}

func (a *App) run(ctx context.Context, budget time.Duration) error {
	failed := make(chan error, len(a.components))
	procs := make([]running, 0, len(a.components))
	for _, c := range a.components {
		// Detached from ctx: a signal must stop components in order, not all at once.
		cctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		p := running{c, cancel, make(chan struct{})}
		procs = append(procs, p)
		go func() {
			defer close(p.done)
			if err := p.run(cctx); err != nil {
				failed <- fmt.Errorf("%s: %w", p.name, err)
			}
		}()
	}
	a.Log.InfoContext(ctx, "service started", "components", len(procs))

	var cause error
	select {
	case <-ctx.Done():
	case cause = <-failed:
	}
	a.Log.InfoContext(ctx, "shutting down", "budget", budget.String())
	a.Health.Drain()
	deadline := time.NewTimer(budget)
	defer deadline.Stop()
	expired := false
	for i := len(procs) - 1; i >= 0; i-- {
		p := procs[i]
		p.cancel()
		if expired {
			continue
		}
		select {
		case <-p.done:
		case <-deadline.C:
			expired = true
			a.Log.WarnContext(ctx, "shutdown budget exceeded", "component", p.name)
		}
	}
	a.Log.InfoContext(ctx, "service stopped", "clean", !expired)
	return cause
}
