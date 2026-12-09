package postgres

import (
	"context"
	"database/sql"

	"github.com/jmoiron/sqlx"
	_ "github.com/lib/pq"
	"github.com/pkg/errors"
	"github.com/pressly/goose/v3"
	"github.com/sirupsen/logrus"

	"github.com/ntdat104/go-template/internal/config"
)

const DriverName = "postgres"

func Open(ctx context.Context, cfg config.DB) (*sqlx.DB, error) {
	db, err := sqlx.Open(DriverName, cfg.DSN())
	if err != nil {
		return nil, errors.Wrap(err, "postgres: open")
	}
	db.SetMaxOpenConns(cfg.MaxConns)
	db.SetMaxIdleConns(cfg.MinConns)
	db.SetConnMaxLifetime(cfg.MaxConnLifetime)
	db.SetConnMaxIdleTime(cfg.MaxConnIdleTime)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, errors.Wrap(err, "postgres: ping")
	}
	return db, nil
}

func Migrate(ctx context.Context, db *sqlx.DB, log *logrus.Entry) error {
	return MigrateDB(ctx, db.DB, log, "up")
}

func MigrateDB(ctx context.Context, sqlDB *sql.DB, log *logrus.Entry, command string, args ...string) error {
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, mustSub())
	if err != nil {
		return errors.Wrap(err, "migrate")
	}
	log = log.WithContext(ctx)
	switch command {
	case "up":
		res, err := provider.Up(ctx)
		for _, r := range res {
			log.WithFields(logrus.Fields{"source": r.Source.Path, "duration": r.Duration}).Info("migration applied")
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
			log.WithFields(logrus.Fields{
				"version": s.Source.Version, "path": s.Source.Path, "state": s.State, "applied_at": s.AppliedAt,
			}).Info("migration")
		}
		return err
	case "version":
		v, err := provider.GetDBVersion(ctx)
		log.WithField("version", v).Info("db version")
		return err
	default:
		return errors.Errorf("migrate: unknown command %q (args %v)", command, args)
	}
}
