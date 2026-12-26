package observability

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// LatencyBuckets suit both fast reads and slow workflow steps.
var LatencyBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300}

// NewRegistry returns a registry with the Go runtime and process collectors.
func NewRegistry() *prometheus.Registry {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return r
}

// Sample is one series of a scrape-time metric.
type Sample struct {
	Value  float64
	Labels []string
}

// QueryCollector computes gauges from the database when Prometheus scrapes, so
// they are right immediately after a restart and never go stale.
type QueryCollector struct {
	desc  *prometheus.Desc
	query func(context.Context) ([]Sample, error)
	log   *slog.Logger
}

// NewQueryCollector builds a gauge collector backed by query.
func NewQueryCollector(name, help string, labels []string, log *slog.Logger,
	query func(context.Context) ([]Sample, error),
) *QueryCollector {
	return &QueryCollector{prometheus.NewDesc(name, help, labels, nil), query, log}
}

// Describe implements prometheus.Collector.
func (c *QueryCollector) Describe(ch chan<- *prometheus.Desc) { ch <- c.desc }

// Collect implements prometheus.Collector.
func (c *QueryCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	samples, err := c.query(ctx)
	if err != nil {
		c.log.WarnContext(ctx, "metric query failed", "metric", c.desc.String(), "error", err)
		return
	}
	for _, s := range samples {
		ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, s.Value, s.Labels...)
	}
}
