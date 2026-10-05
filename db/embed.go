// Package db embeds SQL migrations so the binary can migrate itself without extra files.
package db

import "embed"

//go:embed migrations/*.sql
var Migrations embed.FS
