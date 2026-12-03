// Package metrics defines the server's Prometheus collectors.
package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

// Server holds server-side collectors. A nil *Server records nothing.
type Server struct {
	httpRequests *prometheus.CounterVec
	httpDuration *prometheus.HistogramVec
	enqueued     *prometheus.CounterVec
	deduped      *prometheus.CounterVec
	reclaimed    *prometheus.CounterVec
	pruned       prometheus.Counter
	cronLeader   prometheus.Gauge
	cronFired    *prometheus.CounterVec
}

// NewServer registers server metrics and the Go/process collectors on reg.
func NewServer(reg prometheus.Registerer) *Server {
	m := &Server{
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_http_requests_total", Help: "HTTP requests by route and status code.",
		}, []string{"route", "method", "code"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "taskq_http_request_duration_seconds", Help: "HTTP request latency by route.",
			Buckets: prometheus.DefBuckets,
		}, []string{"route", "method"}),
		enqueued: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_jobs_enqueued_total", Help: "Jobs inserted via the API.",
		}, []string{"queue"}),
		deduped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_jobs_deduplicated_total", Help: "Enqueues that matched an active unique key.",
		}, []string{"queue"}),
		reclaimed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_jobs_reclaimed_total", Help: "Jobs whose leases expired, by resulting state.",
		}, []string{"state"}),
		pruned: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "taskq_jobs_pruned_total", Help: "Finished jobs deleted by retention.",
		}),
		cronLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "taskq_cron_leader", Help: "1 while this process holds cron leadership.",
		}),
		cronFired: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "taskq_cron_fired_total", Help: "Jobs enqueued by cron schedules.",
		}, []string{"schedule"}),
	}
	reg.MustRegister(m.httpRequests, m.httpDuration, m.enqueued, m.deduped, m.reclaimed, m.pruned, m.cronLeader, m.cronFired)
	return m
}

// ObserveHTTP records one request.
func (m *Server) ObserveHTTP(route, method string, code int, d time.Duration) {
	if m == nil {
		return
	}
	m.httpRequests.WithLabelValues(route, method, strconv.Itoa(code)).Inc()
	m.httpDuration.WithLabelValues(route, method).Observe(d.Seconds())
}

// Enqueued records an API enqueue.
func (m *Server) Enqueued(queue string, duplicate bool) {
	if m == nil {
		return
	}
	if duplicate {
		m.deduped.WithLabelValues(queue).Inc()
		return
	}
	m.enqueued.WithLabelValues(queue).Inc()
}

// Reclaimed records expired-lease reclaims.
func (m *Server) Reclaimed(retried, dead int) {
	if m == nil {
		return
	}
	m.reclaimed.WithLabelValues(string(taskq.StatePending)).Add(float64(retried))
	m.reclaimed.WithLabelValues(string(taskq.StateDead)).Add(float64(dead))
}

// Pruned records retention deletes.
func (m *Server) Pruned(n int64) {
	if m == nil {
		return
	}
	m.pruned.Add(float64(n))
}

// SetCronLeader flips the leader gauge.
func (m *Server) SetCronLeader(v bool) {
	if m == nil {
		return
	}
	if v {
		m.cronLeader.Set(1)
	} else {
		m.cronLeader.Set(0)
	}
}

// CronFired records a schedule firing.
func (m *Server) CronFired(schedule string) {
	if m == nil {
		return
	}
	m.cronFired.WithLabelValues(schedule).Inc()
}

// StatsFunc returns current queue stats; the queue collector calls it on scrape.
type StatsFunc func(ctx context.Context) ([]taskq.QueueStats, error)

// QueueCollector exports per-queue depth gauges, read from the database at
// scrape time so every server replica reports the same numbers.
type QueueCollector struct {
	stats   StatsFunc
	log     *slog.Logger
	jobs    *prometheus.Desc
	paused  *prometheus.Desc
	oldest  *prometheus.Desc
	timeout time.Duration
}

// NewQueueCollector builds a collector over stats.
func NewQueueCollector(stats StatsFunc, log *slog.Logger) *QueueCollector {
	return &QueueCollector{
		stats:   stats,
		log:     log,
		jobs:    prometheus.NewDesc("taskq_queue_jobs", "Jobs per queue and state.", []string{"queue", "state"}, nil),
		paused:  prometheus.NewDesc("taskq_queue_paused", "1 when the queue is paused.", []string{"queue"}, nil),
		oldest:  prometheus.NewDesc("taskq_queue_oldest_pending_age_seconds", "Wait time of the oldest runnable job.", []string{"queue"}, nil),
		timeout: 5 * time.Second,
	}
}

// Describe implements prometheus.Collector.
func (c *QueueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.jobs
	ch <- c.paused
	ch <- c.oldest
}

// Collect implements prometheus.Collector.
func (c *QueueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	stats, err := c.stats(ctx)
	if err != nil {
		c.log.Error("collect queue stats", "err", err)
		return
	}
	for _, q := range stats {
		for st, n := range q.Counts {
			ch <- prometheus.MustNewConstMetric(c.jobs, prometheus.GaugeValue, float64(n), q.Queue, string(st))
		}
		paused := 0.0
		if q.Paused {
			paused = 1
		}
		ch <- prometheus.MustNewConstMetric(c.paused, prometheus.GaugeValue, paused, q.Queue)
		ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, q.OldestPendingAge, q.Queue)
	}
}

// NewRegistry returns a registry with the Go runtime and process collectors.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return reg
}

// Handler serves reg in the Prometheus exposition format.
func Handler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}
