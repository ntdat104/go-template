-- name: CreateProduct :one
INSERT INTO products (code, name, price, stock, created_by, last_modified_by)
VALUES (@code, @name, @price, @stock, @actor, @actor)
RETURNING *;

-- name: GetProductByCode :one
SELECT * FROM products
WHERE code = @code;

-- name: ExistsProductByCode :one
SELECT EXISTS (SELECT 1 FROM products WHERE code = @code);

-- name: UpdateProductDetails :one
UPDATE products
SET name = @name, price = @price, version = version + 1, last_modified_by = @actor, last_modified_date = now()
WHERE id = @id AND version = @version
RETURNING *;

-- name: UpdateProductStock :one
UPDATE products
SET stock = @stock, version = version + 1, last_modified_by = @actor, last_modified_date = now()
WHERE id = @id AND version = @version
RETURNING *;
