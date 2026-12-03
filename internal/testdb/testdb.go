// Package testdb gives integration tests an isolated, migrated Postgres schema.
// Tests are skipped unless TASKQ_TEST_DATABASE_URL is set.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/synthetics/go-taskq/internal/db"
)

// EnvVar names the connection string used by integration tests.
const EnvVar = "TASKQ_TEST_DATABASE_URL"

// URL returns the test database URL or skips the test.
func URL(t testing.TB) string {
	t.Helper()
	url := os.Getenv(EnvVar)
	if url == "" {
		t.Skipf("%s not set; skipping integration test", EnvVar)
	}
	return url
}

// Schema creates an empty schema, registers its cleanup, and returns its name.
func Schema(t testing.TB) string {
	t.Helper()
	url := URL(t)
	ctx := context.Background()
	admin, err := db.Connect(ctx, url, db.Options{MaxConns: 2})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(admin.Close)

	buf := make([]byte, 6)
	_, _ = rand.Read(buf)
	schema := "taskq_test_" + hex.EncodeToString(buf)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
	})
	return schema
}

// Pool opens a pool on a fresh schema without applying migrations.
func Pool(t testing.TB, schema string, maxConns int) *pgxpool.Pool {
	t.Helper()
	pool, err := db.Connect(context.Background(), URL(t), db.Options{Schema: schema, MaxConns: maxConns})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// New returns a pool on a fresh, fully migrated schema.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	schema := Schema(t)
	pool := Pool(t, schema, 20)
	m, err := db.NewMigrator(pool)
	if err != nil {
		t.Fatalf("migrator: %v", err)
	}
	if _, err := m.Up(context.Background()); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return pool
}

// SchemaURL creates a fresh schema and returns a connection string that
// selects it, for tests that start whole binaries.
func SchemaURL(t testing.TB) string {
	t.Helper()
	url := URL(t)
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return url + sep + "search_path=" + Schema(t)
}
