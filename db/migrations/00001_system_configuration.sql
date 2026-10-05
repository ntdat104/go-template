-- +goose Up
CREATE TABLE system_configuration (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code               VARCHAR(255) NOT NULL,
    name               VARCHAR(255),
    value              TEXT,
    created_by         VARCHAR(50)  NOT NULL,
    created_date       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    last_modified_by   VARCHAR(50),
    last_modified_date TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT uc_system_configuration_code UNIQUE (code)
);

-- +goose Down
DROP TABLE IF EXISTS system_configuration;
