package cli_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/api"
	"github.com/synthetics/go-taskq/internal/cli"
	"github.com/synthetics/go-taskq/internal/store"
	"github.com/synthetics/go-taskq/internal/testdb"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

type result struct {
	code           int
	stdout, stderr string
}

func runCLI(t *testing.T, server, stdin string, args ...string) result {
	t.Helper()
	var out, errOut bytes.Buffer
	env := map[string]string{"TASKQ_SERVER": server, "TASKQ_API_TOKEN": "tok"}
	code := cli.Run(context.Background(), args, cli.Env{
		Stdin: strings.NewReader(stdin), Stdout: &out, Stderr: &errOut,
		Getenv: func(k string) string { return env[k] },
		Now:    func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) },
	})
	return result{code, out.String(), errOut.String()}
}

func TestUsageErrors(t *testing.T) {
	cases := [][]string{
		{},
		{"frobnicate"},
		{"--output", "yaml", "stats"},
		{"enqueue"},
		{"enqueue", "--kind", "k", "--payload", "{nope"},
		{"enqueue", "--kind", "k", "--payload", "{}", "--payload-file", "x"},
		{"enqueue", "--kind", "k", "--delay", "1m", "--run-at", "2030-01-01T00:00:00Z"},
		{"enqueue", "--kind", "k", "--run-at", "tomorrow"},
		{"get"},
		{"get", "abc"},
		{"cancel", "1", "2"},
		{"pause"},
		{"cron"},
		{"cron", "set", "--spec", "x"},
		{"cron", "set", "n", "--kind", "k"},
		{"cron", "nope"},
		{"list", "--bogus"},
	}
	for _, args := range cases {
		r := runCLI(t, "http://127.0.0.1:1", "", args...)
		if r.code != 2 || !strings.Contains(r.stderr, "usage:") {
			t.Errorf("%v: code %d stderr %q", args, r.code, r.stderr)
		}
	}
}

func TestHelp(t *testing.T) {
	for _, args := range [][]string{{"help"}, {"-h"}} {
		r := runCLI(t, "http://127.0.0.1:1", "", args...)
		if r.code != 0 || !strings.Contains(r.stdout, "commands:") {
			t.Errorf("%v: %+v", args, r)
		}
	}
}

func TestConnectionErrorExitsOne(t *testing.T) {
	r := runCLI(t, "http://127.0.0.1:1", "", "stats")
	if r.code != 1 || r.stderr == "" {
		t.Fatalf("%+v", r)
	}
}

func TestEndToEnd(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	srv := httptest.NewServer(api.New(api.Options{Store: s, Token: "tok"}))
	defer srv.Close()
	url := srv.URL

	r := runCLI(t, url, "", "--output", "json", "enqueue", "--queue", "emails", "--kind", "send",
		"--payload", `{"to":"x@example.com"}`, "--priority", "3", "--delay", "1h", "--unique-key", "u1")
	if r.code != 0 {
		t.Fatalf("enqueue: %+v", r)
	}
	var res taskq.EnqueueResult
	if err := json.Unmarshal([]byte(r.stdout), &res); err != nil {
		t.Fatal(err)
	}
	if !res.Job.RunAt.Equal(time.Date(2030, 1, 1, 1, 0, 0, 0, time.UTC)) || res.Job.Priority != 3 {
		t.Fatalf("enqueued job: %+v", res.Job)
	}
	id := res.Job.ID

	if r := runCLI(t, url, "", "enqueue", "--queue", "emails", "--kind", "send", "--unique-key", "u1"); r.code != 0 || !strings.Contains(r.stdout, "duplicate of active") {
		t.Fatalf("dedup: %+v", r)
	}

	file := filepath.Join(t.TempDir(), "p.json")
	if err := os.WriteFile(file, []byte(`{"from":"file"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if r := runCLI(t, url, "", "enqueue", "--queue", "emails", "--kind", "send", "--payload-file", file); r.code != 0 {
		t.Fatalf("payload file: %+v", r)
	}
	if r := runCLI(t, url, `{"from":"stdin"}`, "enqueue", "--queue", "emails", "--kind", "send", "--payload-file", "-"); r.code != 0 {
		t.Fatalf("payload stdin: %+v", r)
	}

	r = runCLI(t, url, "", "get", itoa(id))
	if r.code != 0 || !strings.Contains(r.stdout, "unique_key:") || !strings.Contains(r.stdout, `{"to":"x@example.com"}`) {
		t.Fatalf("get: %+v", r)
	}
	r = runCLI(t, url, "", "list", "--queue", "emails", "--limit", "2")
	if r.code != 0 || strings.Count(r.stdout, "\n") != 4 || !strings.Contains(r.stdout, "more: --cursor") {
		t.Fatalf("list (header + 2 rows + cursor): %+v", r)
	}
	if r := runCLI(t, url, "", "pause", "emails"); r.code != 0 || !strings.Contains(r.stdout, "true") {
		t.Fatalf("pause: %+v", r)
	}
	if r := runCLI(t, url, "", "resume", "emails"); r.code != 0 {
		t.Fatalf("resume: %+v", r)
	}
	r = runCLI(t, url, "", "stats")
	if r.code != 0 || !strings.Contains(r.stdout, "emails") {
		t.Fatalf("stats: %+v", r)
	}
	if r := runCLI(t, url, "", "cancel", itoa(id)); r.code != 0 || !strings.Contains(r.stdout, "cancelled") {
		t.Fatalf("cancel: %+v", r)
	}
	if r := runCLI(t, url, "", "cancel", itoa(id)); r.code != 1 || !strings.Contains(r.stderr, "409") {
		t.Fatalf("second cancel should fail with 409: %+v", r)
	}
	if r := runCLI(t, url, "", "retry", itoa(id)); r.code != 0 || !strings.Contains(r.stdout, "pending") {
		t.Fatalf("retry: %+v", r)
	}
	if r := runCLI(t, url, "", "get", "999999"); r.code != 1 || !strings.Contains(r.stderr, "not_found") {
		t.Fatalf("get missing: %+v", r)
	}

	if r := runCLI(t, url, "", "cron", "set", "nightly", "--spec", "0 3 * * *", "--queue", "reports", "--kind", "cpu.primes", "--payload", `{"limit":1000}`); r.code != 0 || !strings.Contains(r.stdout, "next_run_at:") {
		t.Fatalf("cron set: %+v", r)
	}
	if r := runCLI(t, url, "", "cron", "list"); r.code != 0 || !strings.Contains(r.stdout, "nightly") {
		t.Fatalf("cron list: %+v", r)
	}
	if r := runCLI(t, url, "", "--output", "json", "cron", "get", "nightly"); r.code != 0 || !strings.Contains(r.stdout, `"spec": "0 3 * * *"`) {
		t.Fatalf("cron get: %+v", r)
	}
	if r := runCLI(t, url, "", "cron", "set", "bad", "--spec", "whenever", "--kind", "k"); r.code != 1 || !strings.Contains(r.stderr, "spec") {
		t.Fatalf("cron bad spec: %+v", r)
	}
	if r := runCLI(t, url, "", "cron", "delete", "nightly"); r.code != 0 {
		t.Fatalf("cron delete: %+v", r)
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }
