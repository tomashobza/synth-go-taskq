package worker

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

const (
	outcomeSucceeded   = "succeeded"
	outcomeRetried     = "retried"
	outcomeDead        = "dead"
	outcomeLeaseLost   = "lease_lost"
	outcomeReportError = "report_error"
)

// Metrics are the worker's Prometheus collectors. A nil *Metrics is valid and
// records nothing.
type Metrics struct {
	processed       *prometheus.CounterVec
	duration        *prometheus.HistogramVec
	inFlight        *prometheus.GaugeVec
	panics          *prometheus.CounterVec
	dequeueErrors   *prometheus.CounterVec
	heartbeatErrors prometheus.Counter
}

// NewMetrics creates and registers worker metrics on reg.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		processed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_worker_jobs_processed_total",
			Help: "Jobs processed by outcome.",
		}, []string{"queue", "kind", "outcome"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "taskq_worker_job_duration_seconds",
			Help:    "Handler run time per attempt.",
			Buckets: prometheus.ExponentialBuckets(0.005, 3, 12),
		}, []string{"queue", "kind"}),
		inFlight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "taskq_worker_jobs_in_flight",
			Help: "Jobs currently running in this worker.",
		}, []string{"queue"}),
		panics: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_worker_handler_panics_total",
			Help: "Handler panics recovered by the worker.",
		}, []string{"queue", "kind"}),
		dequeueErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_worker_dequeue_errors_total",
			Help: "Failed dequeue calls.",
		}, []string{"queue"}),
		heartbeatErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "taskq_worker_heartbeat_errors_total",
			Help: "Failed heartbeat calls.",
		}),
	}
	reg.MustRegister(m.processed, m.duration, m.inFlight, m.panics, m.dequeueErrors, m.heartbeatErrors)
	return m
}

func (m *Metrics) started(j taskq.Job) {
	if m == nil {
		return
	}
	m.inFlight.WithLabelValues(j.Queue).Inc()
}

func (m *Metrics) stopped(j taskq.Job, d time.Duration) {
	if m == nil {
		return
	}
	m.inFlight.WithLabelValues(j.Queue).Dec()
	m.duration.WithLabelValues(j.Queue, j.Kind).Observe(d.Seconds())
}

func (m *Metrics) outcome(j taskq.Job, outcome string) {
	if m == nil {
		return
	}
	m.processed.WithLabelValues(j.Queue, j.Kind, outcome).Inc()
}

func (m *Metrics) panicked(j taskq.Job) {
	if m == nil {
		return
	}
	m.panics.WithLabelValues(j.Queue, j.Kind).Inc()
}

func (m *Metrics) dequeueError(queue string) {
	if m == nil {
		return
	}
	m.dequeueErrors.WithLabelValues(queue).Inc()
}

func (m *Metrics) heartbeatError() {
	if m == nil {
		return
	}
	m.heartbeatErrors.Inc()
}
