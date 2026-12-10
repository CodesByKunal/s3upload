// Package metrics defines the Prometheus metrics the service exports on
// /metrics. See docs/DESIGN.md ("Monitoring and alerting") for the alerts
// built on top of them.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Webhooks counts webhook deliveries by outcome: created, duplicate,
	// refreshed, conflict, bad_signature, bad_json, invalid, store_error.
	Webhooks = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "recording_webhooks_total",
		Help: "Webhook deliveries by outcome.",
	}, []string{"result"})

	// Recordings counts terminal and notable lifecycle events:
	// stored, failed, expired, expired_on_arrival, retry, lease_reclaimed.
	Recordings = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "recording_events_total",
		Help: "Recording lifecycle events.",
	}, []string{"event"})

	TransferBytes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "recording_transfer_bytes_total",
		Help: "Bytes copied from the partner into our bucket.",
	}, []string{"type"})

	TransferSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "recording_transfer_seconds",
		Help:    "Time to copy one recording, successful transfers only.",
		Buckets: []float64{0.5, 1, 2, 5, 10, 30, 60, 120, 300, 600, 1200},
	}, []string{"type"})

	InFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "recording_transfers_in_flight",
		Help: "Transfers currently running in this process.",
	})

	// ByStatus is refreshed periodically from the database.
	ByStatus = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "recordings_by_status",
		Help: "Number of recordings in each status.",
	}, []string{"status"})

	// OldestPendingSeconds is the age of the oldest RECEIVED row whose next
	// attempt is due. It is the "queue lag" alert signal.
	OldestPendingSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "recordings_oldest_pending_seconds",
		Help: "Age of the oldest recording waiting to be downloaded.",
	})

	// MinTimeToExpirySeconds is the smallest remaining link lifetime among
	// pending rows. Alert when it drops below a few minutes.
	MinTimeToExpirySeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "recordings_min_time_to_expiry_seconds",
		Help: "Smallest remaining link lifetime among pending recordings.",
	})
)
