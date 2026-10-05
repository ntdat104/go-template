// Package repository gives access to PostgreSQL through sqlc-generated queries (package db)
// and provides explicit transactions with after-commit hooks.
package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ntdat104/go-template/internal/repository/db"
)

// Store is the entry point of the persistence layer.
type Store struct {
	pool *pgxpool.Pool
	*db.Queries
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, Queries: db.New(pool)}
}

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Tx is a running transaction. Use Tx.Queries for statements that must be atomic.
type Tx struct {
	*db.Queries
	afterCommit []func()
}

// AfterCommit registers fn to run once the transaction has committed successfully
// (≈ TransactionSynchronization.afterCommit). It is not run on rollback.
func (t *Tx) AfterCommit(fn func()) { t.afterCommit = append(t.afterCommit, fn) }

// InTx runs fn in a transaction: commit if fn returns nil, rollback otherwise (also on panic).
func (s *Store) InTx(ctx context.Context, fn func(ctx context.Context, tx *Tx) error) (err error) {
	pgTx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	tx := &Tx{Queries: s.WithTx(pgTx)}
	defer func() {
		if p := recover(); p != nil {
			_ = pgTx.Rollback(context.WithoutCancel(ctx))
			panic(p)
		}
		if err != nil {
			if rbErr := pgTx.Rollback(context.WithoutCancel(ctx)); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
				err = errors.Join(err, fmt.Errorf("rollback: %w", rbErr))
			}
		}
	}()

	if err = fn(ctx, tx); err != nil {
		return err
	}
	if err = pgTx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	for _, hook := range tx.afterCommit {
		hook()
	}
	return nil
}

// IsNoRows reports whether err means "no row returned".
func IsNoRows(err error) bool { return errors.Is(err, pgx.ErrNoRows) }
