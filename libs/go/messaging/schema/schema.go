// Package schema applies the library's tables with goose, tracking them in a history table of their
// own so the library's versions never collide with a service's (ADR-0087, ADR-0092).
package schema

import (
	"context"
	"embed"
	"fmt"
	"io/fs"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

// HistoryTable is goose's version table for the library's migrations.
const HistoryTable = "goose_db_version_messaging"

// Migrate applies the library's migrations. Services run their own migrations first (ADR-0088).
// A Postgres advisory lock serialises instances that start at the same time.
// It needs 2 pool connections at once (the advisory-lock session and the migration), so a pool with
// MaxConns=1 deadlocks.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool) // closing it does not close the pool
	defer db.Close()
	fsys, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	p, err := goose.NewProvider(goose.DialectPostgres, db, fsys,
		goose.WithTableName(HistoryTable),
		goose.WithSessionLocker(locker),
		goose.WithDisableGlobalRegistry(true))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("messaging schema: %w", err)
	}
	return nil
}
