// Command migrate manages database migrations (embedded in the binary).
//
//	go run ./cmd/migrate up|down|redo|reset|status|version
//	go run ./cmd/migrate create <name>   # creates db/migrations/<seq>_<name>.sql
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/ntdat104/go-template/internal/config"
	"github.com/ntdat104/go-template/internal/platform/logger"
	"github.com/ntdat104/go-template/internal/platform/postgres"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "migrate:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: migrate up|down|redo|reset|status|version|create <name>")
	}
	if args[0] == "create" {
		if len(args) < 2 {
			return fmt.Errorf("usage: migrate create <name>")
		}
		goose.SetSequential(true)
		return goose.Create(nil, "db/migrations", args[1], "sql")
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := logger.New("info", "text", cfg.App.Name, cfg.App.Env)
	slog.SetDefault(log)

	sqlDB, err := sql.Open("pgx", cfg.DB.DSN())
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	return postgres.MigrateDB(context.Background(), sqlDB, log, args[0], args[1:]...)
}
