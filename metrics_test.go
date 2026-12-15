package gokafkaoutboxrelay_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	relay "github.com/Trysac/u1302-go-kafka-outbox-relay"
)

func TestNewMetricsForErrors(t *testing.T) {
	if _, err := relay.NewMetricsFor(nil); err == nil {
		t.Fatal("a nil registry must be rejected")
	}
	reg := relay.NewRegistry()
	if _, err := relay.NewMetricsFor(reg); err != nil {
		t.Fatalf("first registration: %v", err)
	}
	_, err := relay.NewMetricsFor(reg)
	if got := relayErrorCode(t, err); got != relay.ErrCodeRegistry {
		t.Fatalf("duplicate registration code = %q, want %q", got, relay.ErrCodeRegistry)
	}
	if err := reg.Register(nil); err == nil {
		t.Fatal("registering nil metrics must be rejected")
	}
	var nilReg *relay.Registry
	if err := nilReg.Register(relay.NewMetrics()); err == nil {
		t.Fatal("a nil registry must reject registrations")
	}
}

func TestMetricsHandler(t *testing.T) {
	reg := relay.NewRegistry()
	m, err := relay.NewMetricsFor(reg)
	if err != nil {
		t.Fatalf("NewMetricsFor: %v", err)
	}
	m.PublishedTotal.Add(3)
	m.PublishFailures.Inc()
	m.LagSeconds.Set(12.5)
	m.BatchDuration.Observe(0.25)
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	srv := httptest.NewServer(mux)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	text := string(body)
	for _, want := range []string{
		"gokafkaoutboxrelay_published_total 3",
		"gokafkaoutboxrelay_publish_failures_total 1",
		"gokafkaoutboxrelay_lag_seconds 12.5",
		"gokafkaoutboxrelay_batch_duration_seconds_bucket",
		"gokafkaoutboxrelay_batch_duration_seconds_count 1",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics output missing %q", want)
		}
	}
}

func TestNewMetricsDefault(t *testing.T) {
	m1 := relay.NewMetrics()
	m2 := relay.NewMetrics()
	if m1 == nil || m2 == nil {
		t.Fatal("NewMetrics returned nil")
	}
	m1.PublishedTotal.Inc()
	if got := m1.PublishedTotal.Value(); got != 1 {
		t.Fatalf("published_total = %v, want 1", got)
	}
	if m1.Handler() == nil || m2.Handler() == nil {
		t.Fatal("nil handler")
	}
	var zero relay.Metrics
	if zero.Handler() == nil {
		t.Fatal("a zero Metrics must still expose a handler")
	}
	// Nil collectors must not panic.
	zero.PublishedTotal.Inc()
	zero.LagSeconds.Set(2)
	zero.BatchDuration.Observe(0.5)
	if got := zero.PublishedTotal.Value(); got != 0 {
		t.Fatalf("nil counter value = %v, want 0", got)
	}
}

func TestHistogram(t *testing.T) {
	h := relay.NewMetrics().BatchDuration
	h.Observe(0.01)
	h.Observe(3)
	if got := h.Count(); got != 2 {
		t.Fatalf("count = %d, want 2", got)
	}
	if got := h.Sum(); got < 3.009 || got > 3.011 {
		t.Fatalf("sum = %v, want ~3.01", got)
	}
}
