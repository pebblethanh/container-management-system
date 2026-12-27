package metrics

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
)

func TestContainerUp_FR_MS_05(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := New(reg)
	up := func() map[string]float64 {
		families, err := reg.Gather()
		require.NoError(t, err)
		out := map[string]float64{}
		for _, f := range families {
			if f.GetName() != "cms_container_up" {
				continue
			}
			for _, s := range f.GetMetric() {
				out[s.GetLabel()[0].GetValue()] = s.GetGauge().GetValue()
			}
		}
		return out
	}
	require.Empty(t, up(), "nothing probed yet")

	id := uuid.New()
	for _, tt := range []struct {
		name   string
		probes []domain.Probe
		want   map[string]float64
	}{
		{"answers", []domain.Probe{{ContainerID: id, Result: domain.Up}}, map[string]float64{id.String(): 1}},
		{"crashed", []domain.Probe{{ContainerID: id, Result: domain.Down, Reason: "not running"}}, map[string]float64{id.String(): 0}},
		{"stopped by its user", []domain.Probe{{ContainerID: id, Result: domain.Excluded}}, map[string]float64{}},
		{"down again", []domain.Probe{{ContainerID: id, Result: domain.Down}}, map[string]float64{id.String(): 0}},
		{"deleted", nil, map[string]float64{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m.Cycle(time.Millisecond, tt.probes)
			require.Equal(t, tt.want, up())
		})
	}
}
