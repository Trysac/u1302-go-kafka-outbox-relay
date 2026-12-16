package gokafkaoutboxrelay

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// Metric names exposed on /metrics.
const (
	metricPublishedTotal  = "gokafkaoutboxrelay_published_total"
	metricPublishFailures = "gokafkaoutboxrelay_publish_failures_total"
	metricLagSeconds      = "gokafkaoutboxrelay_lag_seconds"
	metricBatchDuration   = "gokafkaoutboxrelay_batch_duration_seconds"
)

// Counter is a monotonically increasing metric.
type Counter struct {
	mu sync.Mutex
	v  float64
}

// Add adds delta to the counter.
func (c *Counter) Add(delta float64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.v += delta
}

// Inc adds one to the counter.
func (c *Counter) Inc() { c.Add(1) }

// Value returns the current value of the counter.
func (c *Counter) Value() float64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.v
}

// Gauge is a metric that can go up and down.
type Gauge struct {
	mu sync.Mutex
	v  float64
}

// Set replaces the value of the gauge.
func (g *Gauge) Set(v float64) {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.v = v
}

// Value returns the current value of the gauge.
func (g *Gauge) Value() float64 {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.v
}

// Histogram counts observations into cumulative buckets.
type Histogram struct {
	mu      sync.Mutex
	buckets []float64
	counts  []uint64
	sum     float64
	count   uint64
}

// newHistogram builds a histogram with the default bucket layout.
func newHistogram() *Histogram {
	return &Histogram{buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}, counts: make([]uint64, 11)}
}

// Observe records one observation.
func (h *Histogram) Observe(v float64) {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sum += v
	h.count++
	for i, upper := range h.buckets {
		if v <= upper {
			h.counts[i]++
		}
	}
}

// Count returns the number of observations recorded so far.
func (h *Histogram) Count() uint64 {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.count
}

// Sum returns the sum of all observations.
func (h *Histogram) Sum() float64 {
	if h == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sum
}

// Metrics are the Prometheus metrics the relay updates: published total,
// failures, lag seconds and batch duration. Create them with [NewMetrics]
// or [NewMetricsFor], and expose them with [Metrics.Handler] on /metrics.
type Metrics struct {
	PublishedTotal  *Counter
	PublishFailures *Counter
	LagSeconds      *Gauge
	BatchDuration   *Histogram
}

// newMetrics builds unregistered collectors.
func newMetrics() *Metrics {
	return &Metrics{
		PublishedTotal:  &Counter{},
		PublishFailures: &Counter{},
		LagSeconds:      &Gauge{},
		BatchDuration:   newHistogram(),
	}
}

// metricNames lists the metric names a Metrics registers, in a stable order.
func metricNames() []string {
	return []string{metricPublishedTotal, metricPublishFailures, metricLagSeconds, metricBatchDuration}
}

// Registry is a minimal collector registry: it rejects metric sets whose
// names are already registered, like a Prometheus registry does.
type Registry struct {
	mu      sync.Mutex
	metrics map[string]*Metrics
}

// NewRegistry builds an empty registry.
func NewRegistry() *Registry {
	return &Registry{metrics: make(map[string]*Metrics)}
}

// Register adds m to the registry; it fails when a metric name is taken.
func (r *Registry) Register(m *Metrics) error {
	if r == nil {
		return &Error{Code: ErrCodeRegistry, Message: "registry is nil"}
	}
	if m == nil {
		return &Error{Code: ErrCodeRegistry, Message: "metrics are nil"}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.metrics == nil {
		r.metrics = make(map[string]*Metrics)
	}
	for _, name := range metricNames() {
		if _, ok := r.metrics[name]; ok {
			return &Error{Code: ErrCodeRegistry, Message: "registering metrics collector failed: duplicate metric " + name}
		}
	}
	for _, name := range metricNames() {
		r.metrics[name] = m
	}
	return nil
}

// NewMetricsFor builds the metrics and registers them on reg.
func NewMetricsFor(reg *Registry) (*Metrics, error) {
	if reg == nil {
		return nil, &Error{Code: ErrCodeRegistry, Message: "registry is nil"}
	}
	m := newMetrics()
	if err := reg.Register(m); err != nil {
		return nil, &Error{Code: ErrCodeRegistry, Message: "registering metrics collector failed", Err: err}
	}
	return m, nil
}

// NewMetrics builds metrics that are not registered anywhere; their
// Handler still exposes them.
func NewMetrics() *Metrics {
	return newMetrics()
}

// Handler serves the metrics in the Prometheus text exposition format;
// mount it on /metrics.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprint(w, m.expose())
	})
}

// expose renders the metrics in the Prometheus text exposition format.
func (m *Metrics) expose() string {
	var b strings.Builder
	if m == nil {
		return ""
	}
	writeCounter := func(name, help string, c *Counter) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %s\n", name, help, name, name, formatValue(c.Value()))
	}
	writeCounter(metricPublishedTotal, "Outbox events published to Kafka.", m.PublishedTotal)
	writeCounter(metricPublishFailures, "Outbox batches whose publish failed.", m.PublishFailures)
	fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n",
		metricLagSeconds, "Age in seconds of the oldest event in the last published batch.",
		metricLagSeconds, metricLagSeconds, formatValue(m.LagSeconds.Value()))
	fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s histogram\n",
		metricBatchDuration, "Duration in seconds of outbox publish batches.", metricBatchDuration)
	m.BatchDuration.mu.Lock()
	buckets := append([]float64(nil), m.BatchDuration.buckets...)
	counts := append([]uint64(nil), m.BatchDuration.counts...)
	sum, count := m.BatchDuration.sum, m.BatchDuration.count
	m.BatchDuration.mu.Unlock()
	for i, upper := range buckets {
		var c uint64
		if i < len(counts) {
			c = counts[i]
		}
		fmt.Fprintf(&b, "%s_bucket{le=\"%s\"} %d\n", metricBatchDuration, formatValue(upper), c)
	}
	fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %s\n%s_count %d\n",
		metricBatchDuration, count, metricBatchDuration, formatValue(sum), metricBatchDuration, count)
	return b.String()
}

// formatValue renders a float the way the Prometheus text format expects.
func formatValue(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}
