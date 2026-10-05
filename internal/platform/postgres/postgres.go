// Package postgres creates the pgx pool and runs goose migrations.
package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/ntdat104/go-template/internal/config"
)

func NewPool(ctx context.Context, cfg config.DB) (*pgxpool.Pool, error) {
	pc, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		return nil, fmt.Errorf("postgres: parse config: %w", err)
	}
	pc.MaxConns = cfg.MaxConns
	pc.MinConns = cfg.MinConns
	pc.MaxConnLifetime = cfg.MaxConnLifetime
	pc.MaxConnIdleTime = cfg.MaxConnIdleTime

	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("postgres: connect: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres: ping: %w", err)
	}
	return pool, nil
}

// Migrate applies the embedded migrations (≈ Liquibase on startup).
func Migrate(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer sqlDB.Close()
	return MigrateDB(ctx, sqlDB, log, "up")
}

// MigrateDB runs a goose command ("up", "down", "status", "redo", "reset", "version").
func MigrateDB(ctx context.Context, sqlDB *sql.DB, log *slog.Logger, command string, args ...string) error {
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, mustSub())
	if err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	switch command {
	case "up":
		res, err := provider.Up(ctx)
		for _, r := range res {
			log.InfoContext(ctx, "migration applied", "source", r.Source.Path, "duration", r.Duration)
		}
		return err
	case "down":
		_, err := provider.Down(ctx)
		return err
	case "reset":
		_, err := provider.DownTo(ctx, 0)
		return err
	case "redo":
		if _, err := provider.Down(ctx); err != nil {
			return err
		}
		_, err := provider.UpByOne(ctx)
		return err
	case "status":
		statuses, err := provider.Status(ctx)
		for _, s := range statuses {
			log.InfoContext(ctx, "migration", "version", s.Source.Version, "path", s.Source.Path, "state", s.State, "applied_at", s.AppliedAt)
		}
		return err
	case "version":
		v, err := provider.GetDBVersion(ctx)
		log.InfoContext(ctx, "db version", "version", v)
		return err
	default:
		return fmt.Errorf("migrate: unknown command %q (args %v)", command, args)
	}
}
