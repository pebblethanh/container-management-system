package app

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/frozenlake208/container-management-system/internal/container/domain"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

// fakeStore is an in-memory catalog. A failed transaction leaves no trace.
type fakeStore struct {
	rows    map[uuid.UUID]domain.Container
	handled map[uuid.UUID]contracts.Payload
	events  []contracts.ContainerEvent
	replies []contracts.Payload
	err     error
}

func (s *fakeStore) Get(_ context.Context, id uuid.UUID) (domain.Container, error) {
	c, ok := s.rows[id]
	if !ok {
		return c, domain.ErrNotFound
	}
	return c, s.err
}

func (s *fakeStore) List(_ context.Context, f Filter) ([]domain.Container, error) {
	var out []domain.Container
	for _, c := range s.rows {
		if (f.Owner == nil || *f.Owner == c.OwnerID) && len(out) < f.Limit {
			out = append(out, c)
		}
	}
	return out, s.err
}

func (s *fakeStore) Active(context.Context) ([]domain.Container, error) {
	var out []domain.Container
	for _, c := range s.rows {
		if c.Operable() == nil {
			out = append(out, c)
		}
	}
	return out, s.err
}

func (s *fakeStore) NameTaken(_ context.Context, owner uuid.UUID, name string) (bool, error) {
	for _, c := range s.rows {
		if c.OwnerID == owner && c.Spec.Name == name && c.State != domain.Failed && c.State != domain.Deleted {
			return true, nil
		}
	}
	return false, s.err
}

func (s *fakeStore) Handled(_ context.Context, id uuid.UUID) (bool, error) {
	_, ok := s.handled[id]
	return ok, s.err
}
func (s *fakeStore) LastDockerEvent(context.Context) (time.Time, error) { return time.Time{}, s.err }

func (s *fakeStore) InTx(_ context.Context, fn func(Tx) error) error {
	if s.err != nil {
		return s.err
	}
	t := &fakeTx{s: s, rows: map[uuid.UUID]domain.Container{}}
	if err := fn(t); err != nil {
		return err
	}
	for id, c := range t.rows {
		s.rows[id] = c
	}
	s.events = append(s.events, t.events...)
	if t.claimed != nil {
		s.handled[*t.claimed] = t.reply
	}
	if t.reply != nil {
		s.replies = append(s.replies, t.reply)
	}
	return nil
}

type fakeTx struct {
	s       *fakeStore
	rows    map[uuid.UUID]domain.Container
	events  []contracts.ContainerEvent
	claimed *uuid.UUID
	reply   contracts.Payload
}

func (t *fakeTx) Lock(ctx context.Context, id uuid.UUID) (domain.Container, error) {
	if c, ok := t.rows[id]; ok {
		return c, nil
	}
	return t.s.Get(ctx, id)
}

func (t *fakeTx) Insert(ctx context.Context, c domain.Container) error {
	if _, exists := t.s.rows[c.ID]; exists {
		return nil
	}
	if taken, _ := t.s.NameTaken(ctx, c.OwnerID, c.Spec.Name); taken {
		return domain.ErrNameTaken
	}
	t.rows[c.ID] = c
	return nil
}
func (t *fakeTx) Update(_ context.Context, c domain.Container) error { t.rows[c.ID] = c; return nil }
func (t *fakeTx) Publish(_ context.Context, e contracts.ContainerEvent) error {
	t.events = append(t.events, e)
	return nil
}

func (t *fakeTx) Begin(_ context.Context, cmd contracts.Envelope) (bool, error) {
	if r, ok := t.s.handled[cmd.MessageID]; ok {
		t.reply = r
		return true, nil
	}
	t.claimed = &cmd.MessageID
	return false, nil
}

func (t *fakeTx) Reply(_ context.Context, _ contracts.Envelope, p contracts.Payload) error {
	t.reply = p
	return nil
}

// fakeDocker keeps containers in a map and fails operations on request.
type fakeDocker struct {
	running map[string]bool // by host name; present means created
	fail    map[string]error
	calls   []string
	exits   bool // started containers exit at once
	cpu     uint64
	now     func() time.Time
}

func (d *fakeDocker) do(op, ref string) error {
	d.calls = append(d.calls, op)
	if err := d.fail[op]; err != nil {
		return err
	}
	if _, ok := d.running[ref]; !ok && ref != "" {
		return ErrNoContainer
	}
	return nil
}
func (d *fakeDocker) EnsureImage(context.Context, string) error { return d.do("pull", "") }
func (d *fakeDocker) Create(_ context.Context, c domain.Container) (string, error) {
	if err := d.do("create", ""); err != nil {
		return "", err
	}
	d.running[c.Host()] = false
	return "docker-" + c.Host(), nil
}

func (d *fakeDocker) Start(_ context.Context, ref string) error {
	err := d.do("start", ref)
	if err == nil {
		d.running[ref] = !d.exits
	}
	return err
}

func (d *fakeDocker) Stop(_ context.Context, ref string, _ time.Duration) error {
	err := d.do("stop", ref)
	if err == nil {
		d.running[ref] = false
	}
	return err
}

func (d *fakeDocker) Restart(ctx context.Context, ref string, _ time.Duration) error {
	if err := d.do("restart", ref); err != nil {
		return err
	}
	return d.Start(ctx, ref)
}

func (d *fakeDocker) Remove(_ context.Context, ref string) error {
	if err := d.do("remove", ""); err != nil {
		return err
	}
	delete(d.running, ref)
	return nil
}

func (d *fakeDocker) runtime(ref string) Runtime {
	id, _ := uuid.Parse(ref[len("cms-"):])
	return Runtime{ContainerID: id, DockerID: ref, Running: d.running[ref], Health: domain.HealthNone, ExitCode: 1, Ports: []contracts.Port{{Container: 80, Host: 32768, Protocol: "tcp"}}}
}

func (d *fakeDocker) Inspect(_ context.Context, ref string) (Runtime, error) {
	if err := d.do("inspect", ref); err != nil {
		return Runtime{}, err
	}
	return d.runtime(ref), nil
}

func (d *fakeDocker) List(context.Context) ([]Runtime, error) {
	var out []Runtime
	for ref := range d.running {
		out = append(out, d.runtime(ref))
	}
	return out, d.fail["list"]
}

func (d *fakeDocker) Sample(_ context.Context, ref string) (Sample, error) {
	if err := d.do("sample", ref); err != nil {
		return Sample{}, err
	}
	d.cpu += uint64(500 * time.Millisecond)
	return Sample{At: d.now(), CPUNanos: d.cpu, MemoryBytes: 1 << 20}, nil
}

func (d *fakeDocker) Logs(_ context.Context, ref string, _ int, _ bool, emit func(string, string) error) error {
	if err := d.do("logs", ref); err != nil {
		return err
	}
	return emit("stdout", "hello")
}

func (d *fakeDocker) Events(ctx context.Context, _ time.Time, _ func(context.Context, DockerEvent) error) error {
	<-ctx.Done()
	return ctx.Err()
}

type fakeMetrics map[string]int

func (m fakeMetrics) DriftDetected(k string)      { m[k]++ }
func (fakeMetrics) DriftCurrent(_ map[string]int) {}

type fixture struct {
	*Service
	store  *fakeStore
	docker *fakeDocker
	drift  fakeMetrics
	clock  time.Time
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		store:  &fakeStore{rows: map[uuid.UUID]domain.Container{}, handled: map[uuid.UUID]contracts.Payload{}},
		docker: &fakeDocker{running: map[string]bool{}, fail: map[string]error{}},
		drift:  fakeMetrics{}, clock: time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC),
	}
	f.docker.now = func() time.Time { return f.clock }
	f.Service = New(f.store, f.docker, slog.New(slog.NewTextHandler(io.Discard, nil)),
		Config{PullTimeout: time.Second, StopTimeout: time.Second, StatsInterval: time.Second, StatsWorkers: 1}, f.drift)
	f.now = f.docker.now
	return f
}
