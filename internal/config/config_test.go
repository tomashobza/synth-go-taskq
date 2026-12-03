package config_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/internal/config"
)

func env(kv map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := kv[k]
		return v, ok
	}
}

func TestServerDefaults(t *testing.T) {
	c, err := config.LoadServer(nil, env(map[string]string{"TASKQ_DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":8900" || !c.Migrate || !c.Cron || c.ReclaimInterval != 5*time.Second || c.LogFormat != "json" {
		t.Fatalf("defaults: %+v", c)
	}
}

func TestFlagOverridesEnv(t *testing.T) {
	c, err := config.LoadServer(
		[]string{"--listen", ":9999", "--cron=false"},
		env(map[string]string{"TASKQ_DATABASE_URL": "postgres://x", "TASKQ_LISTEN": ":8901", "TASKQ_RETENTION": "1h"}),
	)
	if err != nil {
		t.Fatal(err)
	}
	if c.Listen != ":9999" || c.Cron || c.Retention != time.Hour {
		t.Fatalf("precedence: %+v", c)
	}
}

func TestServerErrors(t *testing.T) {
	_, err := config.LoadServer(nil, env(map[string]string{"TASKQ_CRON_INTERVAL": "soon", "TASKQ_MIGRATE": "maybe"}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, want := range []string{"TASKQ_CRON_INTERVAL", "TASKQ_MIGRATE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
	if _, err := config.LoadServer(nil, env(nil)); err == nil || !strings.Contains(err.Error(), "database URL is required") {
		t.Fatalf("missing database URL: %v", err)
	}
	if _, err := config.LoadServer([]string{"--no-such-flag"}, env(nil)); err == nil {
		t.Fatal("unknown flag accepted")
	}
}

func TestWorkerConfig(t *testing.T) {
	c, err := config.LoadWorker([]string{"--queues", "emails=3, reports"}, env(map[string]string{
		"TASKQ_DATABASE_URL": "postgres://x", "TASKQ_DB_MAX_CONNS": "4",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(c.Queues, map[string]int{"emails": 3, "reports": 1}) || c.DBMaxConns != 4 {
		t.Fatalf("worker: %+v", c)
	}
	_, err = config.LoadWorker([]string{"--lease-ttl", "1s"}, env(map[string]string{"TASKQ_DATABASE_URL": "x"}))
	if err == nil || !strings.Contains(err.Error(), "lease-ttl") {
		t.Fatalf("short lease accepted: %v", err)
	}
}

func TestParseQueues(t *testing.T) {
	bad := []string{"", ",", "a=0", "a=x", "=3", "a=1,a=2"}
	for _, s := range bad {
		if _, err := config.ParseQueues(s); err == nil {
			t.Errorf("%q: expected error", s)
		}
	}
	q, err := config.ParseQueues("a=2,b,,c = 5")
	if err != nil || !maps.Equal(q, map[string]int{"a": 2, "b": 1, "c": 5}) {
		t.Fatalf("got %v %v", q, err)
	}
}
