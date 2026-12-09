package db

import (
	"context"
	"encoding/json"

	"github.com/jmoiron/sqlx"
)

const productColumns = `id, code, name, price, stock, version, created_by, created_date, last_modified_by, last_modified_date`

const createProduct = `
INSERT INTO products (code, name, price, stock, created_by, last_modified_by)
VALUES ($1, $2, $3, $4, $5, $5)
RETURNING ` + productColumns

type CreateProductParams struct {
	Code  string      `json:"code"`
	Name  string      `json:"name"`
	Price json.Number `json:"price"`
	Stock int32       `json:"stock"`
	Actor string      `json:"actor"`
}

func (q *Queries) CreateProduct(ctx context.Context, arg CreateProductParams) (Product, error) {
	var i Product
	err := sqlx.GetContext(ctx, q.db, &i, createProduct, arg.Code, arg.Name, arg.Price.String(), arg.Stock, arg.Actor)
	return i, err
}

const existsProductByCode = `SELECT EXISTS (SELECT 1 FROM products WHERE code = $1)`

func (q *Queries) ExistsProductByCode(ctx context.Context, code string) (bool, error) {
	var exists bool
	err := sqlx.GetContext(ctx, q.db, &exists, existsProductByCode, code)
	return exists, err
}

const getProductByCode = `SELECT ` + productColumns + ` FROM products WHERE code = $1`

func (q *Queries) GetProductByCode(ctx context.Context, code string) (Product, error) {
	var i Product
	err := sqlx.GetContext(ctx, q.db, &i, getProductByCode, code)
	return i, err
}

const updateProductDetails = `
UPDATE products
SET name = $1, price = $2, version = version + 1, last_modified_by = $3, last_modified_date = now()
WHERE id = $4 AND version = $5
RETURNING ` + productColumns

type UpdateProductDetailsParams struct {
	Name    string      `json:"name"`
	Price   json.Number `json:"price"`
	Actor   *string     `json:"actor"`
	ID      int64       `json:"id"`
	Version int64       `json:"version"`
}

func (q *Queries) UpdateProductDetails(ctx context.Context, arg UpdateProductDetailsParams) (Product, error) {
	var i Product
	err := sqlx.GetContext(ctx, q.db, &i, updateProductDetails, arg.Name, arg.Price.String(), arg.Actor, arg.ID, arg.Version)
	return i, err
}

const updateProductStock = `
UPDATE products
SET stock = $1, version = version + 1, last_modified_by = $2, last_modified_date = now()
WHERE id = $3 AND version = $4
RETURNING ` + productColumns

type UpdateProductStockParams struct {
	Stock   int32   `json:"stock"`
	Actor   *string `json:"actor"`
	ID      int64   `json:"id"`
	Version int64   `json:"version"`
}

func (q *Queries) UpdateProductStock(ctx context.Context, arg UpdateProductStockParams) (Product, error) {
	var i Product
	err := sqlx.GetContext(ctx, q.db, &i, updateProductStock, arg.Stock, arg.Actor, arg.ID, arg.Version)
	return i, err
}
