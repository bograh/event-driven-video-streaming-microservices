// Package db opens a deployable's database: its own schema in the shared media database, selected
// through search_path, with its migrations and the messaging library's tables inside it (spec §5.2).
package db

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"regexp"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/schema"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

var schemaName = regexp.MustCompile(`^[a-z_][a-z0-9_]*$`)

// Open creates schemaName if missing, connects with search_path set to it, applies the service's
// migrations and then the messaging library's (ADR-0088). Concurrent starts are serialised by goose's
// advisory lock.
func Open(ctx context.Context, databaseURL, schemaName string) (*pgxpool.Pool, error) {
	if !schemaNameValid(schemaName) {
		return nil, fmt.Errorf("db: invalid schema name %q", schemaName)
	}
	conn, err := pgx.Connect(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: connect: %w", err)
	}
	err = createSchema(ctx, conn, schemaName)
	conn.Close(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: create schema: %w", err)
	}

	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schemaName
	if cfg.MaxConns < 4 {
		cfg.MaxConns = 4 // schema.Migrate needs 2 connections at once
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("db: %w", err)
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	if err := schema.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// createSchema runs "create schema if not exists" under an advisory lock: concurrent first starts
// otherwise race inside Postgres's catalog and one fails with a unique violation.
func createSchema(ctx context.Context, conn *pgx.Conn, name string) error {
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext('media-processing-schema'))"); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "create schema if not exists "+name); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func schemaNameValid(s string) bool { return schemaName.MatchString(s) }

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	db := stdlib.OpenDBFromPool(pool)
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
		goose.WithSessionLocker(locker), goose.WithDisableGlobalRegistry(true))
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("db: migrations: %w", err)
	}
	return nil
}
