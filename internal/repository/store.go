package repository

import (
	"context"
	"database/sql"

	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
	"github.com/pkg/errors"

	"github.com/ntdat104/go-template/internal/repository/db"
)

type Store struct {
	db *sqlx.DB
	*db.Queries
}

func NewStore(sqlDB *sqlx.DB) *Store {
	return &Store{db: sqlDB, Queries: db.New(sqlDB)}
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

type Tx struct {
	*db.Queries
	afterCommit []func()
}

func (t *Tx) AfterCommit(fn func()) { t.afterCommit = append(t.afterCommit, fn) }

func (s *Store) InTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) (err error) {
	sqlTx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return errors.Wrap(err, "begin tx")
	}
	tx := &Tx{Queries: s.WithTx(sqlTx)}
	defer func() {
		if p := recover(); p != nil {
			_ = sqlTx.Rollback()
			panic(p)
		}
		if err != nil {
			if rbErr := sqlTx.Rollback(); rbErr != nil && !errors.Is(rbErr, sql.ErrTxDone) {
				err = errors.WithMessagef(err, "rollback: %v", rbErr)
			}
		}
	}()

	if err = fn(ctx, tx); err != nil {
		return err
	}
	if err = sqlTx.Commit(); err != nil {
		return errors.Wrap(err, "commit tx")
	}
	for _, hook := range tx.afterCommit {
		hook()
	}
	return nil
}

func IsNoRows(err error) bool { return errors.Is(err, sql.ErrNoRows) }

const uniqueViolation = "23505"

func IsUniqueViolation(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == uniqueViolation
}
