-- name: InsertInboxEvent :one
-- Idempotent: trùng key thì không insert và không trả về dòng nào (pgx.ErrNoRows).
INSERT INTO inbox_events (code, request_id, topic, kafka_partition, kafka_offset, kafka_key, kafka_timestamp, event_type,
                          aggregate_code, aggregate_type, payload, status, created_by, last_modified_by)
VALUES (@code, @request_id, @topic, @kafka_partition, @kafka_offset, @kafka_key, @kafka_timestamp, @event_type,
        @aggregate_code, @aggregate_type, @payload, 'PENDING', @actor, @actor)
ON CONFLICT (kafka_key) DO NOTHING
RETURNING *;

-- name: ClaimInboxEvent :one
UPDATE inbox_events
SET status = 'PROCESSING', attempts = attempts + 1, last_modified_date = now()
WHERE code = @code AND status = 'PENDING'
RETURNING *;

-- name: ClaimInboxBatch :many
UPDATE inbox_events
SET status = 'PROCESSING', attempts = attempts + 1, last_modified_date = now()
WHERE id IN (
    SELECT i.id FROM inbox_events i
    WHERE i.status IN ('PENDING', 'PROCESSING', 'FAILED')
      AND i.last_modified_date < now() - make_interval(secs => @stale_seconds::float8)
      AND i.attempts < @max_attempts::int
    ORDER BY i.id
    LIMIT @batch_size::int
    FOR UPDATE SKIP LOCKED
)
RETURNING *;

-- name: MarkInboxSucceeded :exec
UPDATE inbox_events
SET status = 'SUCCESS', processed_at = now(), last_error = NULL, last_modified_date = now()
WHERE code = @code;

-- name: MarkInboxFailed :exec
UPDATE inbox_events
SET status = 'FAILED', last_error = @last_error, last_modified_date = now()
WHERE code = @code;
