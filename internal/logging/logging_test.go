package logging_test

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/synthetics/go-taskq/internal/logging"
)

func TestJSONLoggerFiltersByLevel(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "warn", "json", "taskq-test")
	if err != nil {
		t.Fatal(err)
	}
	log.Info("hidden")
	log.Warn("shown", "job_id", 7)
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("want exactly one JSON line, got %q: %v", buf.String(), err)
	}
	if rec["msg"] != "shown" || rec["service"] != "taskq-test" || rec["job_id"] != float64(7) {
		t.Fatalf("record: %v", rec)
	}
}

func TestRejectsBadSettings(t *testing.T) {
	if _, err := logging.New(&bytes.Buffer{}, "loud", "json", "s"); err == nil {
		t.Fatal("bad level accepted")
	}
	if _, err := logging.New(&bytes.Buffer{}, "info", "xml", "s"); err == nil {
		t.Fatal("bad format accepted")
	}
}
