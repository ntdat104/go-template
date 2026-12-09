package db

import (
	"github.com/jmoiron/sqlx"
)

type DBTX interface {
	sqlx.ExtContext
}

func New(db DBTX) *Queries {
	return &Queries{db: db}
}

type Queries struct {
	db DBTX
}

func (q *Queries) WithTx(tx *sqlx.Tx) *Queries {
	return &Queries{db: tx}
}
