package metrics_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func TestQueueCollector(t *testing.T) {
	stats := []taskq.QueueStats{{
		Queue: "emails", Paused: true, OldestPendingAge: 12.5,
		Counts: map[taskq.State]int{taskq.StatePending: 3, taskq.StateDead: 1},
	}}
	var err error
	c := metrics.NewQueueCollector(func(context.Context) ([]taskq.QueueStats, error) { return stats, err }, slog.New(slog.DiscardHandler))
	reg := prometheus.NewRegistry()
	reg.MustRegister(c)
	expected := `
# HELP taskq_queue_jobs Jobs per queue and state.
# TYPE taskq_queue_jobs gauge
taskq_queue_jobs{queue="emails",state="dead"} 1
taskq_queue_jobs{queue="emails",state="pending"} 3
# HELP taskq_queue_oldest_pending_age_seconds Wait time of the oldest runnable job.
# TYPE taskq_queue_oldest_pending_age_seconds gauge
taskq_queue_oldest_pending_age_seconds{queue="emails"} 12.5
# HELP taskq_queue_paused 1 when the queue is paused.
# TYPE taskq_queue_paused gauge
taskq_queue_paused{queue="emails"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected)); err != nil {
		t.Fatal(err)
	}
	err = errors.New("db down")
	if n, gerr := testutil.GatherAndCount(reg); gerr != nil || n != 0 {
		t.Fatalf("failing stats should export nothing, got %d series (%v)", n, gerr)
	}
}

func TestNilServerIsNoop(t *testing.T) {
	var m *metrics.Server
	m.ObserveHTTP("/", "GET", 200, 0)
	m.Enqueued("q", true)
	m.Reclaimed(1, 1)
	m.Pruned(3)
	m.SetCronLeader(true)
	m.CronFired("x")
}

func TestServerCounters(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := metrics.NewServer(reg)
	m.Enqueued("q", false)
	m.Enqueued("q", true)
	m.Reclaimed(2, 1)
	m.SetCronLeader(true)
	expected := `
# HELP taskq_cron_leader 1 while this process holds cron leadership.
# TYPE taskq_cron_leader gauge
taskq_cron_leader 1
# HELP taskq_jobs_deduplicated_total Enqueues that matched an active unique key.
# TYPE taskq_jobs_deduplicated_total counter
taskq_jobs_deduplicated_total{queue="q"} 1
# HELP taskq_jobs_enqueued_total Jobs inserted via the API.
# TYPE taskq_jobs_enqueued_total counter
taskq_jobs_enqueued_total{queue="q"} 1
# HELP taskq_jobs_reclaimed_total Jobs whose leases expired, by resulting state.
# TYPE taskq_jobs_reclaimed_total counter
taskq_jobs_reclaimed_total{state="dead"} 1
taskq_jobs_reclaimed_total{state="pending"} 2
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(expected),
		"taskq_cron_leader", "taskq_jobs_deduplicated_total", "taskq_jobs_enqueued_total", "taskq_jobs_reclaimed_total"); err != nil {
		t.Fatal(err)
	}
}
