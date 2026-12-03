// Command taskq-worker runs the example job handlers (webhook delivery and
// CPU-bound work) against a taskq database.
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
	"syscall"
	"time"

	"github.com/synthetics/go-taskq/internal/config"
	"github.com/synthetics/go-taskq/internal/db"
	"github.com/synthetics/go-taskq/internal/examples"
	"github.com/synthetics/go-taskq/internal/logging"
	"github.com/synthetics/go-taskq/internal/metrics"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/pkg/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:], os.LookupEnv, os.Stdout, nil)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "taskq-worker:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, lookup func(string) (string, bool), stdout io.Writer, ready chan<- string) error {
	cfg, err := config.LoadWorker(args, lookup)
	if err != nil {
		return err
	}
	log, err := logging.New(stdout, cfg.LogLevel, cfg.LogFormat, "taskq-worker")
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

	reg := metrics.NewRegistry()
	w, err := worker.New(store.New(pool), worker.Config{
		Queues:        cfg.Queues,
		LeaseTTL:      cfg.LeaseTTL,
		PollInterval:  cfg.PollInterval,
		ShutdownGrace: cfg.ShutdownGrace,
		JobTimeout:    cfg.JobTimeout,
		Logger:        log,
		Metrics:       worker.NewMetrics(reg),
	})
	if err != nil {
		return err
	}
	examples.Register(w, examples.Options{
		WebhookSecret: cfg.WebhookSecret,
		HTTPClient:    &http.Client{Timeout: cfg.WebhookTimeout},
	})

	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics.Handler(reg))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if err := pool.Ping(r.Context()); err != nil {
			http.Error(w, "database unreachable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ErrorLog: slog.NewLogLogger(log.Handler(), slog.LevelWarn)}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.MetricsListen)
	if err != nil {
		return err
	}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server", "err", err)
		}
	}()
	log.Info("taskq-worker started", "worker_id", w.ID(), "metrics_addr", ln.Addr().String())
	if ready != nil {
		ready <- ln.Addr().String()
	}

	runErr := w.Run(ctx)
	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelShutdown()
	_ = srv.Shutdown(shutdownCtx)
	return runErr
}
