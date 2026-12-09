package goqueue

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

// migrateLockID is an arbitrary constant used as a Postgres advisory lock key
// so that several processes starting at once do not race on the DDL.
const migrateLockID int64 = 7_420_117_001

// Migrate creates the goqueue table and indexes if they do not exist.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("goqueue: acquire conn for migrate: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock($1)", migrateLockID); err != nil {
		return fmt.Errorf("goqueue: take migrate lock: %w", err)
	}
	defer func() {
		// Use a fresh context so the unlock still runs if ctx was cancelled.
		_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", migrateLockID)
	}()

	if _, err := conn.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("goqueue: apply schema: %w", err)
	}
	return nil
}
