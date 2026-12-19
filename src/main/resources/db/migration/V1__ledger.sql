-- Current balance per account, in minor units. Created on the first event for the account.
CREATE TABLE accounts (
    account_id    TEXT PRIMARY KEY,
    balance_minor BIGINT NOT NULL
);

-- One row per PaymentInitiated event the ledger has accepted: the idempotency key.
-- Written in the same transaction as the ledger entry and the balance change.
-- settled_sent records whether payment-settled was published for it.
CREATE TABLE processed_events (
    event_id            UUID PRIMARY KEY,
    payment_id          UUID NOT NULL,
    account_id          TEXT NOT NULL,
    balance_after_minor BIGINT NOT NULL,
    settled_sent        BOOLEAN NOT NULL DEFAULT FALSE,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The ledger itself. id gives the order in which entries were committed.
CREATE TABLE ledger_entries (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            UUID NOT NULL,
    payment_id          UUID NOT NULL,
    account_id          TEXT NOT NULL,
    direction           TEXT NOT NULL CHECK (direction IN ('CREDIT', 'DEBIT')),
    amount_minor        BIGINT NOT NULL CHECK (amount_minor > 0),
    signed_amount_minor BIGINT NOT NULL,
    currency            CHAR(3) NOT NULL,
    sequence            BIGINT NOT NULL,
    balance_after_minor BIGINT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX ledger_entries_account ON ledger_entries (account_id, id);
CREATE INDEX ledger_entries_event ON ledger_entries (event_id);
