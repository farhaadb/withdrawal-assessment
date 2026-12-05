-- Withdrawals service schema (PostgreSQL).
-- Standard SQL wherever possible; Postgres-specific parts are marked.

CREATE TABLE accounts (
    id       BIGINT        PRIMARY KEY,
    balance  NUMERIC(19,2) NOT NULL,
    -- Backstop invariant: no code path (this service, a batch job, a manual fix) can overdraw an account.
    -- The withdrawal itself never relies on it; if it ever fires, that's a bug (500 + alert), not "insufficient funds".
    CONSTRAINT ck_accounts_balance_non_negative CHECK (balance >= 0)
)
-- Every withdrawal updates balance, which isn't indexed. Leaving 10% of each page free lets Postgres write the new
-- row version on the same page with no index writes (a HOT update): less WAL, less bloat on the busiest table.
WITH (fillfactor = 90);

-- The transaction record: one row per withdrawal attempt, kept permanently.
-- It is also the idempotency record: one withdrawal per (account, key), so a retry can never debit twice.
CREATE TABLE withdrawals (
    id                UUID          PRIMARY KEY,                -- the transactionId (UUIDv7)
    account_id        BIGINT        NOT NULL REFERENCES accounts (id),
    idempotency_key   VARCHAR(64)   NOT NULL,                   -- required on every request
    amount            NUMERIC(19,2) NOT NULL CHECK (amount > 0),
    status            VARCHAR(16)   NOT NULL CHECK (status IN ('PENDING', 'COMPLETED', 'REJECTED')),
    rejection_reason  VARCHAR(32),
    balance_after     NUMERIC(19,2),
    created_at        TIMESTAMPTZ   NOT NULL DEFAULT now(),     -- database clock, consistent across instances
    CONSTRAINT ux_withdrawals_idempotency UNIQUE (account_id, idempotency_key)
);

-- Transactional outbox: events committed together with the debit, published afterwards by the relay.
-- Rows are deleted once published, so the table stays tiny.
CREATE TABLE outbox (
    seq         BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- publish order (follows per-account commit order)
    id          UUID        NOT NULL UNIQUE,                           -- the eventId consumers deduplicate on
    account_id  BIGINT      NOT NULL,
    event_type  VARCHAR(64) NOT NULL,
    payload     TEXT        NOT NULL,                                  -- JSON
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts    INT         NOT NULL DEFAULT 0,
    last_error  TEXT
)
-- Every row is inserted then deleted, leaving dead rows behind. Vacuum after a fixed 50 dead rows (the default
-- threshold) instead of 50 + 20% of the table, so cleanup doesn't stall after a backlog and polls stay cheap.
WITH (autovacuum_vacuum_scale_factor = 0);

-- Least privilege for the application. Its password is stored (and rotated) in AWS Secrets Manager.
-- No DDL, and no DELETE on the transaction record.
CREATE ROLE withdrawals_app LOGIN;
GRANT SELECT, UPDATE                 ON accounts    TO withdrawals_app;
GRANT SELECT, INSERT, UPDATE         ON withdrawals TO withdrawals_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON outbox      TO withdrawals_app;
