package db

import (
	"context"

	"github.com/jmoiron/sqlx"
)

const systemConfigurationColumns = `id, code, name, value, created_by, created_date, last_modified_by, last_modified_date`

const createSystemConfiguration = `
INSERT INTO system_configuration (code, name, value, created_by, last_modified_by)
VALUES ($1, $2, $3, $4, $4)
RETURNING ` + systemConfigurationColumns

type CreateSystemConfigurationParams struct {
	Code  string  `json:"code"`
	Name  *string `json:"name"`
	Value *string `json:"value"`
	Actor string  `json:"actor"`
}

func (q *Queries) CreateSystemConfiguration(ctx context.Context, arg CreateSystemConfigurationParams) (SystemConfiguration, error) {
	var i SystemConfiguration
	err := sqlx.GetContext(ctx, q.db, &i, createSystemConfiguration, arg.Code, arg.Name, arg.Value, arg.Actor)
	return i, err
}

const listSystemConfigurations = `SELECT ` + systemConfigurationColumns + ` FROM system_configuration ORDER BY id`

func (q *Queries) ListSystemConfigurations(ctx context.Context) ([]SystemConfiguration, error) {
	items := []SystemConfiguration{}
	if err := sqlx.SelectContext(ctx, q.db, &items, listSystemConfigurations); err != nil {
		return nil, err
	}
	return items, nil
}
