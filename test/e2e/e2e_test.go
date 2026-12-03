// Package e2e builds the real binaries and runs server, worker, fakehook and
// taskqctl as separate processes against Postgres.
package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/client"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func build(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..")
	cmd := exec.Command("go", "build", "-o", dir+string(os.PathSeparator), "./cmd/...")
	cmd.Dir = root
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return dir
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// proc is a running binary whose output is kept for failure diagnostics.
type proc struct {
	name string
	cmd  *exec.Cmd
	mu   sync.Mutex
	logs strings.Builder
	done chan error
}

func start(t *testing.T, bin, name string, env []string, args ...string) *proc {
	t.Helper()
	p := &proc{name: name, cmd: exec.Command(filepath.Join(bin, name), args...), done: make(chan error, 1)}
	p.cmd.Env = append(os.Environ(), env...)
	pr, pw := io.Pipe()
	p.cmd.Stdout, p.cmd.Stderr = pw, pw
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(pr)
		for sc.Scan() {
			p.mu.Lock()
			p.logs.WriteString(sc.Text() + "\n")
			p.mu.Unlock()
		}
	}()
	go func() {
		err := p.cmd.Wait()
		_ = pw.Close()
		p.done <- err
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		if t.Failed() {
			t.Logf("--- %s output ---\n%s", name, p.output())
		}
	})
	return p
}

func (p *proc) output() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.logs.String()
}

func (p *proc) stop(t *testing.T) {
	t.Helper()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		if err != nil {
			t.Errorf("%s exited with %v", p.name, err)
		}
	case <-time.After(30 * time.Second):
		t.Errorf("%s did not exit after SIGTERM", p.name)
	}
}

func waitHTTP(t *testing.T, url string) {
	t.Helper()
	waitFor(t, 30*time.Second, url, func() bool {
		resp, err := http.Get(url)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func waitState(t *testing.T, c *client.Client, id int64, want taskq.State) taskq.Job {
	t.Helper()
	var job taskq.Job
	waitFor(t, 30*time.Second, fmt.Sprintf("job %d to be %s", id, want), func() bool {
		j, err := c.Get(context.Background(), id)
		job = j
		return err == nil && j.State == want
	})
	return job
}

func TestEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e builds binaries; skipped in -short mode")
	}
	dbURL := testdb.SchemaURL(t)
	bin := build(t)
	ctx := context.Background()

	hookAddr, apiAddr, workerAddr := freePort(t), freePort(t), freePort(t)
	env := []string{
		"TASKQ_DATABASE_URL=" + dbURL, "TASKQ_API_TOKEN=e2e", "TASKQ_WEBHOOK_SECRET=hook-secret", "TASKQ_LOG_FORMAT=json",
	}
	hook := start(t, bin, "fakehook", env, "--listen", hookAddr)
	waitHTTP(t, "http://"+hookAddr+"/healthz")
	server := start(t, bin, "taskq-server", env, "--listen", apiAddr, "--cron-interval", "200ms", "--reclaim-interval", "200ms")
	waitHTTP(t, "http://"+apiAddr+"/readyz")
	work := start(t, bin, "taskq-worker", env, "--metrics-listen", workerAddr,
		"--queues", "webhooks=4,cpu=2", "--lease-ttl", "3s", "--poll-interval", "100ms", "--shutdown-grace", "5s")
	waitHTTP(t, "http://"+workerAddr+"/healthz")

	c, err := client.New("http://"+apiAddr, client.WithToken("e2e"))
	if err != nil {
		t.Fatal(err)
	}
	enqueue := func(queue, kind, payload string) int64 {
		t.Helper()
		res, err := c.Enqueue(ctx, taskq.EnqueueRequest{Queue: queue, Kind: kind, Payload: json.RawMessage(payload), MaxAttempts: 3})
		if err != nil {
			t.Fatal(err)
		}
		return res.Job.ID
	}

	ok := enqueue("webhooks", "webhook.deliver", `{"url":"http://`+hookAddr+`/hooks/orders","event":"order.paid","body":{"order":7}}`)
	rejected := enqueue("webhooks", "webhook.deliver", `{"url":"http://`+hookAddr+`/status/400","event":"order.paid"}`)
	primes := enqueue("cpu", "cpu.primes", `{"limit":100000}`)

	waitState(t, c, ok, taskq.StateSucceeded)
	dead := waitState(t, c, rejected, taskq.StateDead)
	if dead.Attempts != 1 {
		t.Fatalf("4xx webhook should die on first attempt, took %d", dead.Attempts)
	}
	pj := waitState(t, c, primes, taskq.StateSucceeded)
	if string(pj.Result) != `{"count":9592,"largest":99991}` {
		t.Fatalf("primes result %s", pj.Result)
	}

	resp, err := http.Get("http://" + hookAddr + "/deliveries?endpoint=orders")
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Deliveries []struct {
			DeliveryID string `json:"delivery_id"`
			Verified   bool   `json:"signature_verified"`
		}
	}
	_ = json.NewDecoder(resp.Body).Decode(&got)
	_ = resp.Body.Close()
	if len(got.Deliveries) != 1 || !got.Deliveries[0].Verified || got.Deliveries[0].DeliveryID != fmt.Sprint(ok) {
		t.Fatalf("fakehook deliveries: %+v", got.Deliveries)
	}

	// Cron, driven through the CLI binary.
	ctl := func(args ...string) string {
		t.Helper()
		cmd := exec.Command(filepath.Join(bin, "taskqctl"), append([]string{"--server", "http://" + apiAddr}, args...)...)
		cmd.Env = append(os.Environ(), "TASKQ_API_TOKEN=e2e")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("taskqctl %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	ctl("cron", "set", "chain", "--spec", "@every 1s", "--queue", "cpu", "--kind", "cpu.hashchain", "--payload", `{"seed":"e2e","rounds":1000}`)
	waitFor(t, 30*time.Second, "a cron-fired job to succeed", func() bool {
		l, err := c.List(ctx, taskq.ListFilter{Queue: "cpu", Kind: "cpu.hashchain", State: taskq.StateSucceeded})
		return err == nil && len(l.Jobs) > 0
	})
	if out := ctl("stats", "cpu"); !strings.Contains(out, "cpu") {
		t.Fatalf("stats output: %s", out)
	}

	resp, err = http.Get("http://" + workerAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	for _, want := range []string{
		`taskq_worker_jobs_processed_total{kind="webhook.deliver",outcome="succeeded",queue="webhooks"} 1`,
		`taskq_worker_jobs_processed_total{kind="webhook.deliver",outcome="dead",queue="webhooks"} 1`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("worker metrics missing %s", want)
		}
	}

	work.stop(t)
	server.stop(t)
	hook.stop(t)
	if !strings.Contains(work.output(), `"msg":"worker stopped"`) {
		t.Error("worker did not log a clean stop")
	}
}
