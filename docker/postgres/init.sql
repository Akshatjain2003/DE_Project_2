-- Source system: a small payments bank. Amounts are whole paise, never floats.
CREATE TABLE customers (
    customer_id BIGINT PRIMARY KEY,
    full_name   TEXT        NOT NULL,
    email       TEXT        NOT NULL,
    city        TEXT        NOT NULL,
    risk_tier   TEXT        NOT NULL CHECK (risk_tier IN ('low', 'medium', 'high')),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE accounts (
    account_id            BIGINT PRIMARY KEY,
    customer_id           BIGINT      NOT NULL,
    status                TEXT        NOT NULL DEFAULT 'active',
    opening_balance_paise BIGINT      NOT NULL,
    balance_paise         BIGINT      NOT NULL CHECK (balance_paise >= 0),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE transfers (
    transfer_id     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    from_account_id BIGINT      NOT NULL REFERENCES accounts,
    to_account_id   BIGINT      NOT NULL REFERENCES accounts,
    amount_paise    BIGINT      NOT NULL CHECK (amount_paise > 0),
    status          TEXT        NOT NULL CHECK (status IN ('settled', 'reversed')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (from_account_id <> to_account_id)
);

-- Deletes and updates carry the whole old row, not only its key.
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE accounts  REPLICA IDENTITY FULL;
ALTER TABLE transfers REPLICA IDENTITY FULL;

CREATE PUBLICATION ledger_pub FOR TABLE customers, accounts, transfers;

-- The Iceberg catalog lives in its own database, away from the source system.
CREATE DATABASE iceberg_catalog;
