package postgres

import (
	"io/fs"

	"github.com/ntdat104/go-template/db"
)

func mustSub() fs.FS {
	sub, err := fs.Sub(db.Migrations, "migrations")
	if err != nil {
		panic(err)
	}
	return sub
}
