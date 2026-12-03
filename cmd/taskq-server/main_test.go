package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/client"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func envFrom(kv map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := kv[k]
		return v, ok
	}
}

func TestRunArgumentErrors(t *testing.T) {
	ctx := context.Background()
	cases := map[string][]string{
		"database URL is required":    nil,
		"usage: taskq-server migrate": {"migrate", "--database-url", "postgres://x"},
		"unexpected arguments":        {"--database-url", "postgres://x", "serve-please"},
	}
	for want, args := range cases {
		err := run(ctx, args, envFrom(nil), io.Discard, nil)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: got %v, want %q", args, err, want)
		}
	}
}

func TestMigrateCommand(t *testing.T) {
	url := testdb.SchemaURL(t)
	ctx := context.Background()
	var out bytes.Buffer
	steps := []struct {
		args []string
		want string
	}{
		{[]string{"status"}, "schema version 0 of 2"},
		{[]string{"up"}, "schema version 2 of 2"},
		{[]string{"down"}, "schema version 1 of 2"},
		{[]string{"down", "5"}, "schema version 0 of 2"},
	}
	for _, s := range steps {
		out.Reset()
		args := append([]string{"migrate", "--database-url", url, "--log-format", "text"}, s.args...)
		if err := run(ctx, args, envFrom(nil), &out, nil); err != nil {
			t.Fatalf("%v: %v", s.args, err)
		}
		if !strings.Contains(out.String(), s.want) {
			t.Fatalf("%v: output %q, want %q", s.args, out.String(), s.want)
		}
	}
	if err := run(ctx, []string{"migrate", "--database-url", url, "sideways"}, envFrom(nil), io.Discard, nil); err == nil {
		t.Fatal("unknown action accepted")
	}
}

func TestServeAndShutdown(t *testing.T) {
	url := testdb.SchemaURL(t)
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	var logs bytes.Buffer
	go func() {
		done <- run(ctx, []string{"--listen", "127.0.0.1:0", "--cron-interval", "50ms"},
			envFrom(map[string]string{"TASKQ_DATABASE_URL": url, "TASKQ_API_TOKEN": "t"}), &syncWriter{w: &logs}, ready)
	}()
	var addr string
	select {
	case addr = <-ready:
	case err := <-done:
		t.Fatalf("server exited early: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("server did not start")
	}
	base := "http://" + addr
	c, _ := client.New(base, client.WithToken("t"))
	if _, err := c.Enqueue(ctx, taskq.EnqueueRequest{Queue: "q", Kind: "k"}); err != nil {
		t.Fatal(err)
	}
	wants := []string{`taskq_queue_jobs{queue="q",state="pending"} 1`, `taskq_jobs_enqueued_total{queue="q"} 1`, "taskq_cron_leader 1", "go_goroutines"}
	var missing []string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		resp, err := http.Get(base + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		missing = missing[:0]
		for _, want := range wants {
			if !strings.Contains(string(body), want) {
				missing = append(missing, want)
			}
		}
		if len(missing) == 0 {
			break
		}
	}
	if len(missing) > 0 {
		t.Fatalf("metrics missing %q", missing)
	}
	resp, err := http.Get(base + "/readyz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("readyz: %v %v", resp, err)
	}
	_ = resp.Body.Close()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("server did not stop")
	}
}

// syncWriter serializes writes from the server's goroutines.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}
