-- ─────────────────────────────────────────────────────────────────────────────
-- Banking Source Schema (SQL Server)
-- Simulates a core banking OLTP system
-- ─────────────────────────────────────────────────────────────────────────────

USE banking;
GO

-- ── Merchants ─────────────────────────────────────────────────────────────────
CREATE TABLE dbo.merchants (
    merchant_id      VARCHAR(36)     NOT NULL PRIMARY KEY,
    name             NVARCHAR(200)   NOT NULL,
    category         VARCHAR(100)    NOT NULL,   -- groceries, fuel, dining, etc.
    city             NVARCHAR(100)   NULL,
    country          VARCHAR(3)      NOT NULL DEFAULT 'USA',
    created_at       DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);

-- ── Customers ─────────────────────────────────────────────────────────────────
CREATE TABLE dbo.customers (
    customer_id      VARCHAR(36)     NOT NULL PRIMARY KEY,
    first_name       NVARCHAR(100)   NOT NULL,
    last_name        NVARCHAR(100)   NOT NULL,
    email            VARCHAR(255)    NOT NULL UNIQUE,
    phone            VARCHAR(20)     NULL,
    date_of_birth    DATE            NOT NULL,
    address          NVARCHAR(300)   NULL,
    city             NVARCHAR(100)   NULL,
    state            VARCHAR(50)     NULL,
    country          VARCHAR(3)      NOT NULL DEFAULT 'USA',
    kyc_status       VARCHAR(20)     NOT NULL DEFAULT 'verified',  -- verified | pending | failed
    risk_rating      VARCHAR(10)     NOT NULL DEFAULT 'low',       -- low | medium | high
    created_at       DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
    updated_at       DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);

-- ── Accounts ─────────────────────────────────────────────────────────────────
CREATE TABLE dbo.accounts (
    account_id       VARCHAR(36)     NOT NULL PRIMARY KEY,
    customer_id      VARCHAR(36)     NOT NULL REFERENCES dbo.customers(customer_id),
    account_number   VARCHAR(20)     NOT NULL UNIQUE,
    account_type     VARCHAR(20)     NOT NULL,   -- checking | savings | credit | loan
    balance          DECIMAL(18,2)   NOT NULL DEFAULT 0.00,
    credit_limit     DECIMAL(18,2)   NULL,        -- only for credit accounts
    currency         VARCHAR(3)      NOT NULL DEFAULT 'USD',
    status           VARCHAR(20)     NOT NULL DEFAULT 'active',  -- active | frozen | closed | dormant
    opened_date      DATE            NOT NULL,
    closed_date      DATE            NULL,
    branch_code      VARCHAR(10)     NULL,
    created_at       DATETIME2       NOT NULL DEFAULT GETUTCDATE(),
    updated_at       DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);

-- ── Transactions ──────────────────────────────────────────────────────────────
CREATE TABLE dbo.transactions (
    transaction_id      VARCHAR(36)     NOT NULL PRIMARY KEY,
    account_id          VARCHAR(36)     NOT NULL REFERENCES dbo.accounts(account_id),
    transaction_type    VARCHAR(30)     NOT NULL,  -- deposit | withdrawal | transfer | payment | refund | fee
    amount              DECIMAL(18,2)   NOT NULL,
    currency            VARCHAR(3)      NOT NULL DEFAULT 'USD',
    balance_after       DECIMAL(18,2)   NOT NULL,
    merchant_id         VARCHAR(36)     NULL REFERENCES dbo.merchants(merchant_id),
    merchant_name       NVARCHAR(200)   NULL,
    merchant_category   VARCHAR(100)    NULL,
    channel             VARCHAR(20)     NOT NULL,  -- online | atm | branch | mobile | pos
    reference_number    VARCHAR(50)     NULL,
    counterpart_account VARCHAR(36)     NULL,       -- for transfers
    description         NVARCHAR(500)   NULL,
    status              VARCHAR(20)     NOT NULL DEFAULT 'completed',  -- completed | pending | failed | reversed
    is_flagged          BIT             NOT NULL DEFAULT 0,            -- fraud flag
    created_at          DATETIME2       NOT NULL DEFAULT GETUTCDATE()
);

-- ── Indexes ───────────────────────────────────────────────────────────────────
CREATE INDEX IX_transactions_account_id  ON dbo.transactions(account_id);
CREATE INDEX IX_transactions_created_at  ON dbo.transactions(created_at);
CREATE INDEX IX_transactions_is_flagged  ON dbo.transactions(is_flagged);
CREATE INDEX IX_accounts_customer_id     ON dbo.accounts(customer_id);
CREATE INDEX IX_accounts_status          ON dbo.accounts(status);
GO
