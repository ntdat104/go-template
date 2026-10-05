// Package idgen generates identifiers.
package idgen

import (
	"encoding/hex"

	"github.com/google/uuid"
)

// New returns a UUIDv7 as 32 lowercase hex chars (no dashes).
// v7 is time-ordered, so it keeps B-tree indexes compact compared to random v4.
func New() string {
	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New()
	}
	return hex.EncodeToString(id[:])
}
