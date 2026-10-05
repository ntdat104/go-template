-- +goose Up
CREATE TABLE outbox_events (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code               VARCHAR(255) NOT NULL,
    request_id         VARCHAR(255) NOT NULL,
    aggregate_code     VARCHAR(255) NOT NULL,
    aggregate_type     VARCHAR(255) NOT NULL,
    topic              VARCHAR(255) NOT NULL,
    event_type         VARCHAR(255) NOT NULL,
    payload            JSONB        NOT NULL,
    status             VARCHAR(32)  NOT NULL,
    attempts           INTEGER      NOT NULL DEFAULT 0,
    last_error         TEXT,
    published_at       TIMESTAMPTZ,
    created_by         VARCHAR(50)  NOT NULL,
    created_date       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_modified_by   VARCHAR(50),
    last_modified_date TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uc_outbox_events_code UNIQUE (code)
);

CREATE INDEX idx_outbox_events_aggregate_code ON outbox_events (aggregate_code);
-- Relay chỉ quét các event chưa publish xong, partial index giữ index nhỏ.
CREATE INDEX idx_outbox_events_relay ON outbox_events (status, last_modified_date)
    WHERE status IN ('PENDING', 'SENDING', 'FAILED');

-- +goose Down
DROP TABLE IF EXISTS outbox_events;
