package store

import "github.com/synthetics/go-taskq/internal/db"

// DBOf exposes the underlying connection so tests can fake the passage of time.
func DBOf(s *Store) db.DBTX { return s.db }
