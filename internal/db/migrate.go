package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"path"
	"regexp"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var embedded embed.FS

// Migration is one numbered schema change with its rollback.
type Migration struct {
	Version int
	Name    string
	Up      string
	Down    string
}

var migrationFile = regexp.MustCompile(`^(\d{4})_([a-z0-9_]+)\.(up|down)\.sql$`)

// Migrations returns the embedded migrations in version order.
func Migrations() ([]Migration, error) {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		return nil, err
	}
	return ParseMigrations(sub)
}

// ParseMigrations reads NNNN_name.{up,down}.sql files from fsys. Versions must
// start at 1, be contiguous, and every up must have a matching down.
func ParseMigrations(fsys fs.FS) ([]Migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	byVersion := map[int]*Migration{}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		m := migrationFile.FindStringSubmatch(e.Name())
		if m == nil {
			return nil, fmt.Errorf("migration %q: name must look like 0001_name.up.sql", e.Name())
		}
		version, _ := strconv.Atoi(m[1])
		body, err := fs.ReadFile(fsys, path.Clean(e.Name()))
		if err != nil {
			return nil, err
		}
		mig, ok := byVersion[version]
		if !ok {
			mig = &Migration{Version: version, Name: m[2]}
			byVersion[version] = mig
		} else if mig.Name != m[2] {
			return nil, fmt.Errorf("migration %04d has conflicting names %q and %q", version, mig.Name, m[2])
		}
		if m[3] == "up" {
			mig.Up = string(body)
		} else {
			mig.Down = string(body)
		}
	}
	out := make([]Migration, 0, len(byVersion))
	for _, m := range byVersion {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Version < out[j].Version })
	for i, m := range out {
		if m.Version != i+1 {
			return nil, fmt.Errorf("migration versions must be contiguous from 1: expected %04d, found %04d", i+1, m.Version)
		}
		if m.Up == "" || m.Down == "" {
			return nil, fmt.Errorf("migration %04d_%s needs both up and down files", m.Version, m.Name)
		}
	}
	return out, nil
}

// Migrator applies migrations while holding a per-schema advisory lock, so
// several servers starting at once do not race.
type Migrator struct {
	pool       *pgxpool.Pool
	migrations []Migration
}

// NewMigrator builds a migrator over the embedded migrations.
func NewMigrator(pool *pgxpool.Pool) (*Migrator, error) {
	ms, err := Migrations()
	if err != nil {
		return nil, err
	}
	return &Migrator{pool: pool, migrations: ms}, nil
}

// Latest is the highest known migration version.
func (m *Migrator) Latest() int { return len(m.migrations) }

// Up applies all pending migrations and returns the resulting version.
func (m *Migrator) Up(ctx context.Context) (int, error) {
	return m.To(ctx, m.Latest())
}

// Down rolls back the most recent n migrations.
func (m *Migrator) Down(ctx context.Context, n int) (int, error) {
	cur, err := m.Version(ctx)
	if err != nil {
		return 0, err
	}
	return m.To(ctx, max(cur-n, 0))
}

// Version returns the currently applied version (0 when none).
func (m *Migrator) Version(ctx context.Context) (int, error) {
	if err := m.ensureTable(ctx, m.pool); err != nil {
		return 0, err
	}
	var v int
	err := m.pool.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM schema_migrations`).Scan(&v)
	return v, err
}

// To migrates up or down to exactly target.
func (m *Migrator) To(ctx context.Context, target int) (int, error) {
	if target < 0 || target > m.Latest() {
		return 0, fmt.Errorf("target version %d out of range 0..%d", target, m.Latest())
	}
	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release()

	const lockKey = `hashtext('taskq:migrate:' || current_schema())`
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(`+lockKey+`)`); err != nil {
		return 0, fmt.Errorf("acquire migration lock: %w", err)
	}
	defer func() {
		// note: a fresh context so the lock is released even when ctx was cancelled mid-migration
		_, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(`+lockKey+`)`)
	}()

	if err := m.ensureTable(ctx, conn); err != nil {
		return 0, err
	}
	var cur int
	if err := conn.QueryRow(ctx, `SELECT coalesce(max(version), 0) FROM schema_migrations`).Scan(&cur); err != nil {
		return 0, err
	}
	for cur < target {
		mig := m.migrations[cur]
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, mig.Up); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version, name) VALUES ($1, $2)`, mig.Version, mig.Name)
			return err
		})
		if err != nil {
			return cur, fmt.Errorf("apply %04d_%s: %w", mig.Version, mig.Name, err)
		}
		cur++
	}
	for cur > target {
		mig := m.migrations[cur-1]
		err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, mig.Down); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE version = $1`, mig.Version)
			return err
		})
		if err != nil {
			return cur, fmt.Errorf("revert %04d_%s: %w", mig.Version, mig.Name, err)
		}
		cur--
	}
	return cur, nil
}

func (m *Migrator) ensureTable(ctx context.Context, q Querier) error {
	_, err := q.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    integer PRIMARY KEY,
		name       text NOT NULL,
		applied_at timestamptz NOT NULL DEFAULT now()
	)`)
	return err
}
