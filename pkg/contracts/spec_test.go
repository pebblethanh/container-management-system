package contracts

import (
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/pkg/apperr"
)

func validSpec() ContainerSpec {
	return ContainerSpec{
		Name: "web-1", Image: "nginx:1.27", CPUMillis: 500, MemoryMiB: 256,
		Ports: []Port{{Container: 80}}, Env: map[string]string{"APP_ENV": "dev"}, HealthPath: "/",
	}
}

func TestNormalize_FR_CS_03(t *testing.T) {
	got, err := validSpec().Normalize()
	require.NoError(t, err)
	require.Equal(t, "unless-stopped", got.RestartPolicy)
	require.InDelta(t, 99.5, got.SLATarget, 0)
	require.Equal(t, "tcp", got.Ports[0].Protocol)

	tests := []struct {
		field  string
		mutate func(*ContainerSpec)
	}{
		{"name", func(s *ContainerSpec) { s.Name = "" }},
		{"name", func(s *ContainerSpec) { s.Name = "Web" }},
		{"name", func(s *ContainerSpec) { s.Name = "-a" }},
		{"name", func(s *ContainerSpec) { s.Name = strings.Repeat("a", 64) }},
		{"image", func(s *ContainerSpec) { s.Image = "" }},
		{"image", func(s *ContainerSpec) { s.Image = "nginx latest" }},
		{"cpu_millis", func(s *ContainerSpec) { s.CPUMillis = 9 }},
		{"memory_mib", func(s *ContainerSpec) { s.MemoryMiB = 5 }},
		{"restart_policy", func(s *ContainerSpec) { s.RestartPolicy = "sometimes" }},
		{"sla_target", func(s *ContainerSpec) { s.SLATarget = 100.1 }},
		{"sla_target", func(s *ContainerSpec) { s.SLATarget = -1 }},
		{"sla_target", func(s *ContainerSpec) { s.SLATarget = math.NaN() }},
		{"health_path", func(s *ContainerSpec) { s.HealthPath = "healthz" }},
		{"health_path", func(s *ContainerSpec) { s.Ports = nil }},
		{"health_path", func(s *ContainerSpec) { s.Ports[0].Protocol = "udp" }},
		{"env", func(s *ContainerSpec) { s.Env = map[string]string{"1A": "x"} }},
		{"ports", func(s *ContainerSpec) { s.Ports[0].Container = 0 }},
		{"ports", func(s *ContainerSpec) { s.Ports[0].Host = 80 }},
		{"ports", func(s *ContainerSpec) { s.Ports[0].Protocol = "sctp" }},
		{"ports", func(s *ContainerSpec) { s.Ports = append(s.Ports, Port{Container: 80}) }},
		{"ports", func(s *ContainerSpec) {
			s.Ports = []Port{{Container: 80, Host: 8080}, {Container: 81, Host: 8080}}
		}},
	}
	for _, tt := range tests {
		s := validSpec()
		tt.mutate(&s)
		_, err := s.Normalize()
		var e *apperr.Error
		require.ErrorAs(t, err, &e, "%+v", s)
		require.Equal(t, tt.field, e.Field, e.Detail)
		require.Equal(t, apperr.KindInvalid, e.Kind)
	}
}
