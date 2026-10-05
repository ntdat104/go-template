-- +goose Up
CREATE TABLE inbox_events (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code               VARCHAR(255) NOT NULL,
    request_id         VARCHAR(255) NOT NULL,
    topic              VARCHAR(255) NOT NULL,
    kafka_partition    INTEGER      NOT NULL,
    kafka_offset       BIGINT       NOT NULL,
    kafka_key          VARCHAR(255) NOT NULL,
    kafka_timestamp    BIGINT       NOT NULL,
    event_type         VARCHAR(255) NOT NULL,
    aggregate_code     VARCHAR(255) NOT NULL,
    aggregate_type     VARCHAR(255) NOT NULL,
    payload            JSONB        NOT NULL,
    status             VARCHAR(32)  NOT NULL,
    attempts           INTEGER      NOT NULL DEFAULT 0,
    last_error         TEXT,
    processed_at       TIMESTAMPTZ,
    created_by         VARCHAR(50)  NOT NULL,
    created_date       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_modified_by   VARCHAR(50),
    last_modified_date TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uc_inbox_events_code UNIQUE (code),
    -- Message key = outbox code của bên gửi => unique để dedupe (idempotent consumer).
    CONSTRAINT uc_inbox_events_key UNIQUE (kafka_key)
);

CREATE INDEX idx_inbox_events_aggregate_code ON inbox_events (aggregate_code);
CREATE INDEX idx_inbox_events_sweep ON inbox_events (status, last_modified_date)
    WHERE status IN ('PENDING', 'PROCESSING', 'FAILED');

-- +goose Down
DROP TABLE IF EXISTS inbox_events;
