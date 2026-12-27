// Package metrics exports the monitor's findings to Prometheus.
package metrics

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/frozenlake208/container-management-system/internal/monitor/app"
	"github.com/frozenlake208/container-management-system/internal/monitor/domain"
)

var (
	uptimeDesc   = prometheus.NewDesc("cms_container_uptime_ratio", "Share of probes that were up, 0 to 1.", []string{"container_id", "window"}, nil)
	breachedDesc = prometheus.NewDesc("cms_container_sla_breached", "1 when uptime over 30 days is below the SLA target.", []string{"container_id"}, nil)
	upDesc       = prometheus.NewDesc("cms_container_up", "1 when the last probe was up, 0 when it was down; absent when the container is not expected to run.", []string{"container_id"}, nil)
	restartsDesc = prometheus.NewDesc("cms_container_restarts_total", "Times the container came back after a crash.", []string{"container_id"}, nil)
	cpuDesc      = prometheus.NewDesc("cms_container_cpu_percent", "CPU use; 100 is one full CPU.", []string{"container_id", "owner"}, nil)
	memoryDesc   = prometheus.NewDesc("cms_container_memory_bytes", "Memory use.", []string{"container_id", "owner"}, nil)
	latencyDesc  = prometheus.NewDesc("cms_container_probe_latency_seconds", "Latency of the last answered health probe.", []string{"container_id"}, nil)
)

// Metrics implements app.Metrics. Per-container series come from the latest
// snapshot, so they disappear together with the container.
type Metrics struct {
	probes  *prometheus.CounterVec
	latency prometheus.Histogram
	cycle   prometheus.Histogram

	mu       sync.Mutex
	stats    []app.Stats
	sla      []app.SLA
	last     []domain.Probe
	restarts map[uuid.UUID]float64
}

// New returns Metrics registered with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		probes: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cms_probes_total", Help: "Probe results."}, []string{"result"}),
		latency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "cms_probe_latency_seconds", Help: "Latency of answered health probes.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2},
		}),
		cycle: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "cms_probe_cycle_seconds", Help: "Time to probe every container once.",
			Buckets: []float64{.01, .05, .1, .25, .5, 1, 2, 3, 4, 5, 7.5, 10, 15},
		}),
		restarts: map[uuid.UUID]float64{},
	}
	reg.MustRegister(m, m.probes, m.latency, m.cycle)
	return m
}

// Restarted implements app.Metrics.
func (m *Metrics) Restarted(id uuid.UUID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restarts[id]++
}

// Cycle implements app.Metrics.
func (m *Metrics) Cycle(took time.Duration, probes []domain.Probe) {
	m.cycle.Observe(took.Seconds())
	for _, p := range probes {
		m.probes.WithLabelValues(string(p.Result)).Inc()
		if p.Latency > 0 {
			m.latency.Observe(p.Latency.Seconds())
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.last = probes
	active := make(map[uuid.UUID]float64, len(probes))
	for _, p := range probes {
		active[p.ContainerID] = m.restarts[p.ContainerID]
	}
	m.restarts = active
}

// SetStats implements app.Metrics.
func (m *Metrics) SetStats(s []app.Stats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.stats = s
}

// SetSLA implements app.Metrics.
func (m *Metrics) SetSLA(s []app.SLA) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sla = s
}

// Describe implements prometheus.Collector.
func (m *Metrics) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{uptimeDesc, breachedDesc, upDesc, restartsDesc, cpuDesc, memoryDesc, latencyDesc} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (m *Metrics) Collect(ch chan<- prometheus.Metric) {
	m.mu.Lock()
	defer m.mu.Unlock()
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	for _, s := range m.sla {
		id, breached := s.ContainerID.String(), 0.0
		if s.Breached {
			breached = 1
		}
		gauge(breachedDesc, breached, id)
		for window, percent := range s.Uptime {
			gauge(uptimeDesc, percent/100, id, window)
		}
	}
	for _, s := range m.stats {
		gauge(cpuDesc, s.CPUPercent, s.ContainerID.String(), s.OwnerID.String())
		gauge(memoryDesc, s.MemoryBytes, s.ContainerID.String(), s.OwnerID.String())
	}
	for _, p := range m.last {
		switch p.Result {
		case domain.Up:
			gauge(upDesc, 1, p.ContainerID.String())
		case domain.Down:
			gauge(upDesc, 0, p.ContainerID.String())
		case domain.Excluded: // stopped on purpose or still starting
		}
		if p.Latency > 0 {
			gauge(latencyDesc, p.Latency.Seconds(), p.ContainerID.String())
		}
	}
	for id, n := range m.restarts {
		ch <- prometheus.MustNewConstMetric(restartsDesc, prometheus.CounterValue, n, id.String())
	}
}
