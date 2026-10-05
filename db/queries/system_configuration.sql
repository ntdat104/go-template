-- name: ListSystemConfigurations :many
SELECT * FROM system_configuration
ORDER BY id;

-- name: CreateSystemConfiguration :one
INSERT INTO system_configuration (code, name, value, created_by, last_modified_by)
VALUES (@code, @name, @value, @actor, @actor)
RETURNING *;
