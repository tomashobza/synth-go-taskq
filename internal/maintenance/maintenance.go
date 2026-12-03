// Package maintenance runs the server's background upkeep: reclaiming
// expired leases and pruning old finished jobs.
package maintenance

import (
	"context"
	"log/slog"
	"time"

	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/internal/store"
)

// batchSize bounds each statement so one sweep never holds row locks on a
// huge set of jobs at once.
const batchSize = 500

// Runner performs periodic maintenance. Every server replica may run one;
// SKIP LOCKED keeps their sweeps from overlapping.
type Runner struct {
	Store     *store.Store
	Interval  time.Duration
	Retention time.Duration
	// PruneEvery limits pruning to every Nth sweep; it is far less urgent
	// than reclaiming.
	PruneEvery int
	Logger     *slog.Logger
	Metrics    *metrics.Server
	Now        func() time.Time
}

// Run sweeps until ctx ends.
func (r *Runner) Run(ctx context.Context) {
	t := time.NewTicker(r.Interval)
	defer t.Stop()
	for i := 0; ; i++ {
		r.Reclaim(ctx)
		if r.Retention > 0 && (r.PruneEvery <= 1 || i%r.PruneEvery == 0) {
			r.Prune(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Reclaim returns every expired lease to the queue and reports the totals.
func (r *Runner) Reclaim(ctx context.Context) store.ReclaimResult {
	var total store.ReclaimResult
	for ctx.Err() == nil {
		res, err := r.Store.ReclaimExpired(ctx, batchSize)
		if err != nil {
			if ctx.Err() == nil {
				r.Logger.Error("reclaim expired leases", "err", err)
			}
			break
		}
		total.Retried += res.Retried
		total.Dead += res.Dead
		if res.Retried+res.Dead < batchSize {
			break
		}
	}
	if total.Retried+total.Dead > 0 {
		r.Metrics.Reclaimed(total.Retried, total.Dead)
		r.Logger.Warn("reclaimed expired leases", "retried", total.Retried, "dead", total.Dead)
	}
	return total
}

// Prune deletes finished jobs older than the retention window.
func (r *Runner) Prune(ctx context.Context) int64 {
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	cutoff := now().Add(-r.Retention)
	var total int64
	for ctx.Err() == nil {
		n, err := r.Store.PruneFinished(ctx, cutoff, batchSize)
		if err != nil {
			if ctx.Err() == nil {
				r.Logger.Error("prune finished jobs", "err", err)
			}
			break
		}
		total += n
		if n < batchSize {
			break
		}
	}
	if total > 0 {
		r.Metrics.Pruned(total)
		r.Logger.Info("pruned finished jobs", "count", total, "older_than", cutoff)
	}
	return total
}
