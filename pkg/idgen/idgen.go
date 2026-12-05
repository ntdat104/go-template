package idgen

import (
	"encoding/hex"

	"github.com/google/uuid"
)

func New() string {
	id, err := uuid.NewV7()
	if err != nil {
		id = uuid.New()
	}
	return hex.EncodeToString(id[:])
}
