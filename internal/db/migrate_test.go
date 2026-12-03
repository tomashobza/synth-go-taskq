package db_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/synthetics/go-taskq/internal/db"
	"github.com/synthetics/go-taskq/internal/testdb"
)

func TestEmbeddedMigrationsParse(t *testing.T) {
	ms, err := db.Migrations()
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) < 2 || ms[0].Name != "jobs" {
		t.Fatalf("unexpected migrations: %+v", ms)
	}
}

func TestParseMigrationsRejectsBadSets(t *testing.T) {
	cases := map[string]fstest.MapFS{
		"gap": {
			"0001_a.up.sql": {Data: []byte("x")}, "0001_a.down.sql": {Data: []byte("x")},
			"0003_c.up.sql": {Data: []byte("x")}, "0003_c.down.sql": {Data: []byte("x")},
		},
		"missing down": {"0001_a.up.sql": {Data: []byte("x")}},
		"bad name":     {"init.sql": {Data: []byte("x")}},
		"name clash": {
			"0001_a.up.sql": {Data: []byte("x")}, "0001_b.down.sql": {Data: []byte("x")},
		},
	}
	for name, fsys := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := db.ParseMigrations(fsys); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestParseMigrationsSorts(t *testing.T) {
	ms, err := db.ParseMigrations(fstest.MapFS{
		"0002_b.up.sql": {Data: []byte("B")}, "0002_b.down.sql": {Data: []byte("-B")},
		"0001_a.up.sql": {Data: []byte("A")}, "0001_a.down.sql": {Data: []byte("-A")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if ms[0].Name != "a" || ms[1].Up != "B" || ms[1].Down != "-B" {
		t.Fatalf("got %+v", ms)
	}
}

func TestMigrateUpDownRoundTrip(t *testing.T) {
	schema := testdb.Schema(t)
	pool := testdb.Pool(t, schema, 5)
	ctx := context.Background()
	m, err := db.NewMigrator(pool)
	if err != nil {
		t.Fatal(err)
	}
	exists := func(table string) bool {
		var ok bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, schema+"."+table).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}

	v, err := m.Up(ctx)
	if err != nil || v != m.Latest() {
		t.Fatalf("up: %d %v", v, err)
	}
	if !exists("jobs") || !exists("cron_schedules") {
		t.Fatal("tables missing after up")
	}
	// Idempotent.
	if v, err := m.Up(ctx); err != nil || v != m.Latest() {
		t.Fatalf("second up: %d %v", v, err)
	}
	if v, err := m.Down(ctx, 1); err != nil || v != m.Latest()-1 {
		t.Fatalf("down 1: %d %v", v, err)
	}
	if exists("cron_schedules") || !exists("jobs") {
		t.Fatal("down 1 removed the wrong tables")
	}
	if v, err := m.To(ctx, 0); err != nil || v != 0 {
		t.Fatalf("down to 0: %d %v", v, err)
	}
	if exists("jobs") {
		t.Fatal("jobs still present after full rollback")
	}
	if _, err := m.To(ctx, m.Latest()+1); err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("expected range error, got %v", err)
	}
}

func TestConcurrentMigrateIsSerialized(t *testing.T) {
	schema := testdb.Schema(t)
	pool := testdb.Pool(t, schema, 10)
	ctx := context.Background()
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() {
			m, err := db.NewMigrator(pool)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := m.Up(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	m, _ := db.NewMigrator(pool)
	if n != m.Latest() {
		t.Fatalf("schema_migrations has %d rows, want %d", n, m.Latest())
	}
}
