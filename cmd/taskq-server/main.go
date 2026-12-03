// Command taskq-server serves the taskq HTTP API, runs the cron scheduler
// and background maintenance, and applies migrations.
//
//	taskq-server [flags]                 serve
//	taskq-server migrate [flags] up|status    apply or show migrations
//	taskq-server migrate [flags] down [n]     roll back n migrations (default 1)
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/synthetics/go-taskq/internal/api"
	"github.com/synthetics/go-taskq/internal/config"
	"github.com/synthetics/go-taskq/internal/cron"
	"github.com/synthetics/go-taskq/internal/db"
	"github.com/synthetics/go-taskq/internal/logging"
	"github.com/synthetics/go-taskq/internal/maintenance"
	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, nil)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "taskq-server:", err)
		os.Exit(1)
	}
}

// run is main without process globals. ready, if non-nil, receives the bound
// listen address once the server accepts connections.
func run(ctx context.Context, args []string, lookup func(string) (string, bool), stdout io.Writer, ready chan<- string) error {
	migrating := len(args) > 0 && args[0] == "migrate"
	if migrating {
		args = args[1:]
	}
	cfg, err := config.LoadServer(args, lookup)
	if err != nil {
		return err
	}
	switch {
	case migrating && len(cfg.Args) == 0:
		return errors.New("usage: taskq-server migrate [flags] up|down [n]|status")
	case !migrating && len(cfg.Args) > 0:
		return fmt.Errorf("unexpected arguments %q", cfg.Args)
	}
	log, err := logging.New(stdout, cfg.LogLevel, cfg.LogFormat, "taskq-server")
	if err != nil {
		return err
	}

	startCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	pool, err := db.WaitReady(startCtx, cfg.DatabaseURL, db.Options{MaxConns: cfg.DBMaxConns}, time.Second)
	if err != nil {
		return err
	}
	defer pool.Close()

	if migrating {
		return migrate(ctx, pool, cfg.Args, stdout)
	}
	if cfg.Migrate {
		m, err := db.NewMigrator(pool)
		if err != nil {
			return err
		}
		v, err := m.Up(ctx)
		if err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
		log.Info("database migrated", "version", v)
	}
	return serve(ctx, cfg, pool, log, ready)
}

func migrate(ctx context.Context, pool *pgxpool.Pool, args []string, out io.Writer) error {
	m, err := db.NewMigrator(pool)
	if err != nil {
		return err
	}
	var v int
	switch args[0] {
	case "up":
		v, err = m.Up(ctx)
	case "down":
		n := 1
		if len(args) > 1 {
			if n, err = strconv.Atoi(args[1]); err != nil || n < 1 {
				return fmt.Errorf("migrate down: invalid count %q", args[1])
			}
		}
		v, err = m.Down(ctx, n)
	case "status":
		v, err = m.Version(ctx)
	default:
		return fmt.Errorf("migrate: unknown action %q", args[0])
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "schema version %d of %d\n", v, m.Latest())
	return err
}

func serve(ctx context.Context, cfg config.Server, pool *pgxpool.Pool, log *slog.Logger, ready chan<- string) error {
	st := store.New(pool)
	reg := metrics.NewRegistry()
	m := metrics.NewServer(reg)
	reg.MustRegister(metrics.NewQueueCollector(func(ctx context.Context) ([]taskq.QueueStats, error) {
		return st.Stats(ctx, "")
	}, log))

	handler := api.New(api.Options{
		Store: st, Logger: log, Metrics: m, MetricsHandler: metrics.Handler(reg),
		Ready: pool.Ping, Token: cfg.APIToken,
	})
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
	}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return err
	}

	bgCtx, stopBG := context.WithCancel(ctx)
	defer stopBG()
	var bg sync.WaitGroup
	bg.Go(func() {
		(&maintenance.Runner{
			Store: st, Interval: cfg.ReclaimInterval, Retention: cfg.Retention, PruneEvery: 12,
			Logger: log.With("component", "maintenance"), Metrics: m,
		}).Run(bgCtx)
	})
	if cfg.Cron {
		sched := cron.NewScheduler(pool, cron.Options{Interval: cfg.CronInterval, Logger: log, Metrics: m})
		bg.Go(func() { _ = sched.Run(bgCtx) })
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()
	log.Info("taskq-server listening", "addr", ln.Addr().String(), "auth", cfg.APIToken != "", "cron", cfg.Cron)
	if ready != nil {
		ready <- ln.Addr().String()
	}

	select {
	case err := <-serveErr:
		stopBG()
		bg.Wait()
		return err
	case <-ctx.Done():
	}
	log.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout)
	defer cancel()
	err = srv.Shutdown(shutdownCtx)
	stopBG()
	bg.Wait()
	if err != nil {
		return fmt.Errorf("http shutdown: %w", err)
	}
	log.Info("stopped")
	return nil
}
