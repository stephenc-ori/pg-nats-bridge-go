// Package metrics defines the Prometheus instrumentation for the bridge.
// All collectors are registered on an explicit registry — no globals.
package metrics

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics bundles every collector the bridge exports.
type Metrics struct {
	Registry *prometheus.Registry

	EventsPublished  *prometheus.CounterVec
	PublishErrors    prometheus.Counter
	PublishRetries   prometheus.Counter
	EventsWithoutKey prometheus.Counter
	AckLatency       prometheus.Histogram

	FrontierLSN   prometheus.Gauge
	SlotLagBytes  prometheus.Gauge
	Inflight      prometheus.Gauge
	InflightLimit prometheus.Gauge

	PGReconnects   prometheus.Counter
	NATSReconnects prometheus.Counter

	// lastStatusUnixNano feeds the seconds-since-last-standby-status gauge.
	lastStatusUnixNano atomic.Int64
}

// New builds all collectors on a fresh registry.
func New() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		Registry: reg,
		EventsPublished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "pg_nats_bridge_events_published_total",
			Help: "Events acknowledged by JetStream, by operation and table.",
		}, []string{"op", "schema", "table"}),
		PublishErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg_nats_bridge_publish_errors_total",
			Help: "JetStream publish attempts that failed (before any retry succeeded).",
		}),
		PublishRetries: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg_nats_bridge_publish_retries_total",
			Help: "JetStream publish retry attempts.",
		}),
		EventsWithoutKey: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg_nats_bridge_events_without_key_total",
			Help: "Update/delete events published with key=null because the relation had no usable key columns.",
		}),
		AckLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "pg_nats_bridge_ack_latency_seconds",
			Help:    "Latency from JetStream publish to acknowledgement.",
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 16),
		}),
		FrontierLSN: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg_nats_bridge_frontier_lsn",
			Help: "Current acknowledgement frontier as a decimal LSN (the value reported to PostgreSQL as flushed).",
		}),
		SlotLagBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg_nats_bridge_slot_lag_bytes",
			Help: "pg_current_wal_lsn() - confirmed_flush_lsn for the bridge's slot, in bytes.",
		}),
		Inflight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg_nats_bridge_inflight",
			Help: "Events published to JetStream and not yet acknowledged.",
		}),
		InflightLimit: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "pg_nats_bridge_inflight_limit",
			Help: "Configured publish window size.",
		}),
		PGReconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg_nats_bridge_pg_reconnects_total",
			Help: "Reconnect attempts for the PostgreSQL replication connection.",
		}),
		NATSReconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "pg_nats_bridge_nats_reconnects_total",
			Help: "NATS client reconnects.",
		}),
	}

	lastStatusAge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "pg_nats_bridge_last_status_age_seconds",
		Help: "Seconds since the last standby status update was sent to PostgreSQL (-1 before the first one).",
	}, func() float64 {
		ns := m.lastStatusUnixNano.Load()
		if ns == 0 {
			return -1
		}
		return time.Since(time.Unix(0, ns)).Seconds()
	})

	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.EventsPublished, m.PublishErrors, m.PublishRetries, m.EventsWithoutKey,
		m.AckLatency, m.FrontierLSN, m.SlotLagBytes, m.Inflight, m.InflightLimit,
		m.PGReconnects, m.NATSReconnects, lastStatusAge,
	)
	return m
}

// StatusSent records the wall-clock time of a standby status update.
func (m *Metrics) StatusSent(t time.Time) {
	m.lastStatusUnixNano.Store(t.UnixNano())
}
