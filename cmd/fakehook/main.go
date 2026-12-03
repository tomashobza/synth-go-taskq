// Command fakehook is a local webhook receiver used as the delivery target
// for taskq-worker's webhook handler in development.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/synthetics/go-taskq/internal/fakehook"
	"github.com/synthetics/go-taskq/internal/logging"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fakehook:", err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", envOr("FAKEHOOK_LISTEN", ":8901"), "listen address [$FAKEHOOK_LISTEN]")
	secret := flag.String("secret", os.Getenv("TASKQ_WEBHOOK_SECRET"), "HMAC key to verify signatures [$TASKQ_WEBHOOK_SECRET]")
	flag.Parse()

	log, err := logging.New(os.Stdout, "info", envOr("TASKQ_LOG_FORMAT", "json"), "fakehook")
	if err != nil {
		return err
	}
	rc := &fakehook.Receiver{Secret: []byte(*secret), Log: log}
	srv := &http.Server{Addr: *listen, Handler: rc.Handler(), ReadHeaderTimeout: 5 * time.Second}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	log.Info("fakehook listening", "addr", *listen)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
