package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/config"
)

type recorder struct {
	mu  sync.Mutex
	got []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, s)
}

func run(ctx context.Context, setup func(context.Context, *App) error) error {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return Run(ctx, "test", config.Common{AdminAddr: "127.0.0.1:0", ShutdownTimeout: 300 * time.Millisecond}, log, setup)
}

func TestRun_NFR_11_StopsInReverseOrderAndWaits(t *testing.T) {
	rec := &recorder{}
	ctx, cancel := context.WithCancel(t.Context())
	err := run(ctx, func(_ context.Context, a *App) error {
		a.Closer("db", func() { rec.add("db") })
		a.Closer("relay", func() { rec.add("relay") })
		a.Go("consumer", func(ctx context.Context) error {
			cancel()
			<-ctx.Done()
			time.Sleep(50 * time.Millisecond) // an in-flight handler finishing
			rec.add("consumer")
			return nil
		})
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []string{"consumer", "relay", "db"}, rec.got)
}

func TestRun_NFR_11_BudgetBoundsShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	block := make(chan struct{})
	defer close(block)
	start := time.Now()
	err := run(ctx, func(_ context.Context, a *App) error {
		a.Go("stuck", func(context.Context) error { cancel(); <-block; return nil })
		return nil
	})
	require.NoError(t, err)
	require.Less(t, time.Since(start), 3*time.Second)
}

func TestRun_ComponentFailureStopsService(t *testing.T) {
	boom := errors.New("boom")
	stopped := make(chan struct{})
	err := run(t.Context(), func(_ context.Context, a *App) error {
		a.Closer("db", func() { close(stopped) })
		a.Go("bad", func(context.Context) error { return boom })
		return nil
	})
	require.ErrorIs(t, err, boom)
	<-stopped
}
