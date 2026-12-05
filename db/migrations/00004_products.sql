-- +goose Up
CREATE TABLE products (
    id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code               VARCHAR(64)    NOT NULL,
    name               VARCHAR(255)   NOT NULL,
    price              NUMERIC(19, 2) NOT NULL,
    stock              INTEGER        NOT NULL,
    version            BIGINT         NOT NULL DEFAULT 0,
    created_by         VARCHAR(50)    NOT NULL,
    created_date       TIMESTAMPTZ    NOT NULL DEFAULT now(),
    last_modified_by   VARCHAR(50),
    last_modified_date TIMESTAMPTZ    NOT NULL DEFAULT now(),
    CONSTRAINT uc_products_code UNIQUE (code),
    CONSTRAINT ck_products_stock_non_negative CHECK (stock >= 0)
);

-- +goose Down
DROP TABLE IF EXISTS products;
