package main

import (
	"context"
	"fmt"
	"os"

	"github.com/jmoiron/sqlx"
	"github.com/pkg/errors"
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
		return errors.New("usage: migrate up|down|redo|reset|status|version|create <name>")
	}
	if args[0] == "create" {
		if len(args) < 2 {
			return errors.New("usage: migrate create <name>")
		}
		goose.SetSequential(true)
		return goose.Create(nil, "db/migrations", args[1], "sql")
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := logger.New("info", "text", cfg.App.Name, cfg.App.Env)

	db, err := sqlx.Open(postgres.DriverName, cfg.DB.DSN())
	if err != nil {
		return err
	}
	defer db.Close()
	return postgres.MigrateDB(context.Background(), db.DB, log, args[0], args[1:]...)
}
