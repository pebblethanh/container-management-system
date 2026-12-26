package domain

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
	"github.com/frozenlake208/container-management-system/pkg/contracts"
)

func TestStateMachine_FR_CS_04_RejectsEveryIllegalTransition(t *testing.T) {
	legal := map[[2]State]bool{
		{Pending, Creating}: true, {Pending, Failed}: true,
		{Creating, Running}: true, {Creating, Failed}: true,
		{Running, Stopped}: true, {Running, Deleting}: true, {Running, Failed}: true,
		{Stopped, Running}: true, {Stopped, Deleting}: true, {Stopped, Failed}: true,
		{Deleting, Deleted}: true, {Deleting, Running}: true, {Deleting, Stopped}: true, {Deleting, Failed}: true,
		{Failed, Deleting}: true,
	}
	for _, from := range States {
		for _, to := range States {
			t.Run(string(from)+"→"+string(to), func(t *testing.T) {
				c := Container{State: from}
				err := c.To(to)
				if legal[[2]State{from, to}] {
					require.NoError(t, err)
					require.Equal(t, to, c.State)
				} else {
					require.ErrorIs(t, err, ErrInvalidTransition)
					require.Equal(t, from, c.State, "a rejected transition changes nothing")
				}
			})
		}
	}
}

func TestMarkAndRestore_FR_CS_04(t *testing.T) {
	saga, other := uuid.New(), uuid.New()
	for _, from := range []State{Running, Stopped, Failed} {
		c := Container{State: from}
		require.NoError(t, c.MarkDeleting(saga))
		require.Equal(t, Deleting, c.State)
		require.ErrorIs(t, c.MarkDeleting(other), ErrInvalidTransition, "one delete at a time")
		require.NoError(t, c.RestoreState(other))
		require.Equal(t, Deleting, c.State, "another saga cannot undo it")
		require.NoError(t, c.RestoreState(saga))
		require.Equal(t, from, c.State)
		require.NoError(t, c.RestoreState(saga), "restoring twice is harmless")
		require.Equal(t, from, c.State)
	}
	for _, from := range []State{Pending, Creating, Deleted} {
		c := Container{State: from}
		require.ErrorIs(t, c.MarkDeleting(saga), ErrInvalidTransition)
	}
}

func validSpec() contracts.ContainerSpec {
	return contracts.ContainerSpec{
		Name: "web-1", Image: "nginx:1.27", CPUMillis: 500, MemoryMiB: 256,
		Ports: []contracts.Port{{Container: 80}}, Env: map[string]string{"APP_ENV": "dev"}, HealthPath: "/",
	}
}

func TestNormalizeSpec_FR_CS_03(t *testing.T) {
	got, err := NormalizeSpec(validSpec())
	require.NoError(t, err)
	require.Equal(t, "unless-stopped", got.RestartPolicy)
	require.InDelta(t, 99.5, got.SLATarget, 0)
	require.Equal(t, "tcp", got.Ports[0].Protocol)

	tests := []struct {
		field  string
		mutate func(*contracts.ContainerSpec)
	}{
		{"name", func(s *contracts.ContainerSpec) { s.Name = "" }},
		{"name", func(s *contracts.ContainerSpec) { s.Name = "Web" }},
		{"name", func(s *contracts.ContainerSpec) { s.Name = "-a" }},
		{"name", func(s *contracts.ContainerSpec) { s.Name = strings.Repeat("a", 64) }},
		{"image", func(s *contracts.ContainerSpec) { s.Image = "" }},
		{"image", func(s *contracts.ContainerSpec) { s.Image = "nginx latest" }},
		{"cpu_millis", func(s *contracts.ContainerSpec) { s.CPUMillis = 9 }},
		{"memory_mib", func(s *contracts.ContainerSpec) { s.MemoryMiB = 5 }},
		{"restart_policy", func(s *contracts.ContainerSpec) { s.RestartPolicy = "sometimes" }},
		{"sla_target", func(s *contracts.ContainerSpec) { s.SLATarget = 100.1 }},
		{"sla_target", func(s *contracts.ContainerSpec) { s.SLATarget = -1 }},
		{"sla_target", func(s *contracts.ContainerSpec) { s.SLATarget = math.NaN() }},
		{"health_path", func(s *contracts.ContainerSpec) { s.HealthPath = "healthz" }},
		{"health_path", func(s *contracts.ContainerSpec) { s.Ports = nil }},
		{"health_path", func(s *contracts.ContainerSpec) { s.Ports[0].Protocol = "udp" }},
		{"env", func(s *contracts.ContainerSpec) { s.Env = map[string]string{"1A": "x"} }},
		{"ports", func(s *contracts.ContainerSpec) { s.Ports[0].Container = 0 }},
		{"ports", func(s *contracts.ContainerSpec) { s.Ports[0].Host = 80 }},
		{"ports", func(s *contracts.ContainerSpec) { s.Ports[0].Protocol = "sctp" }},
		{"ports", func(s *contracts.ContainerSpec) { s.Ports = append(s.Ports, contracts.Port{Container: 80}) }},
		{"ports", func(s *contracts.ContainerSpec) {
			s.Ports = []contracts.Port{{Container: 80, Host: 8080}, {Container: 81, Host: 8080}}
		}},
	}
	for _, tt := range tests {
		s := validSpec()
		tt.mutate(&s)
		_, err := NormalizeSpec(s)
		var e *apperr.Error
		require.ErrorAs(t, err, &e, "%+v", s)
		require.Equal(t, tt.field, e.Field, e.Detail)
		require.Equal(t, apperr.KindInvalid, e.Kind)
	}
}

func TestEvent(t *testing.T) {
	spec, err := NormalizeSpec(validSpec())
	require.NoError(t, err)
	c := New(uuid.New(), uuid.New(), uuid.New(), spec)
	e := c.Event(contracts.EventCreated, time.Now())
	require.Equal(t, 80, e.HealthPort)
	require.Equal(t, "cms-"+c.ID.String(), e.Host)
	require.Equal(t, "PENDING", e.State)
	c.Spec.HealthPath = ""
	require.Zero(t, c.HealthPort())
	require.ErrorIs(t, c.Operable(), ErrInvalidTransition)
	c.State = Stopped
	require.NoError(t, c.Operable())
	require.True(t, Running.Valid())
	require.False(t, State("PAUSED").Valid())
}
