-- name: InsertOutboxEvent :one
INSERT INTO outbox_events (code, request_id, aggregate_code, aggregate_type, topic, event_type, payload, status,
                           created_by, last_modified_by)
VALUES (@code, @request_id, @aggregate_code, @aggregate_type, @topic, @event_type, @payload, 'PENDING',
        @actor, @actor)
RETURNING *;

-- name: ClaimOutboxEvent :one
-- Chiếm 1 event PENDING để gửi ngay sau commit. Không trả về dòng nào nếu relay đã lấy trước.
UPDATE outbox_events
SET status = 'SENDING', attempts = attempts + 1, last_modified_date = now()
WHERE code = @code AND status = 'PENDING'
RETURNING *;

-- name: ClaimOutboxBatch :many
-- Relay: lấy các event bị bỏ sót (PENDING quá lâu, FAILED, SENDING bị treo do crash).
-- FOR UPDATE SKIP LOCKED cho phép chạy nhiều instance song song mà không gửi trùng.
UPDATE outbox_events
SET status = 'SENDING', attempts = attempts + 1, last_modified_date = now()
WHERE id IN (
    SELECT o.id FROM outbox_events o
    WHERE o.status IN ('PENDING', 'SENDING', 'FAILED')
      AND o.last_modified_date < now() - make_interval(secs => @stale_seconds::float8)
      AND o.attempts < @max_attempts::int
    ORDER BY o.id
    LIMIT @batch_size::int
    FOR UPDATE SKIP LOCKED
)
RETURNING *;

-- name: MarkOutboxPublished :exec
UPDATE outbox_events
SET status = 'PUBLISHED', published_at = now(), last_error = NULL, last_modified_date = now()
WHERE code = @code;

-- name: MarkOutboxFailed :exec
UPDATE outbox_events
SET status = 'FAILED', last_error = @last_error, last_modified_date = now()
WHERE code = @code;
