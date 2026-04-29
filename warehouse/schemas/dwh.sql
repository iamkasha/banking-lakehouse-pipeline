-- ─────────────────────────────────────────────────────────────────────────────
-- Data Warehouse Schema — Star Schema + SCD Type 2
-- Analytics-ready fact and dimension tables
-- ─────────────────────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS dwh;

-- ── Dimension: Date ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key            INTEGER         NOT NULL PRIMARY KEY,  -- YYYYMMDD
    full_date           DATE            NOT NULL UNIQUE,
    year                INTEGER         NOT NULL,
    quarter             INTEGER         NOT NULL,
    month               INTEGER         NOT NULL,
    month_name          VARCHAR(10)     NOT NULL,
    week_of_year        INTEGER         NOT NULL,
    day_of_month        INTEGER         NOT NULL,
    day_of_week         INTEGER         NOT NULL,
    day_name            VARCHAR(10)     NOT NULL,
    is_weekend          BOOLEAN         NOT NULL,
    is_month_end        BOOLEAN         NOT NULL,
    fiscal_year         INTEGER         NOT NULL,
    fiscal_quarter      INTEGER         NOT NULL
);

-- Populate dim_date 2020–2027
INSERT INTO dwh.dim_date
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER                     AS date_key,
    d                                                    AS full_date,
    EXTRACT(YEAR    FROM d)::INTEGER                     AS year,
    EXTRACT(QUARTER FROM d)::INTEGER                     AS quarter,
    EXTRACT(MONTH   FROM d)::INTEGER                     AS month,
    TO_CHAR(d, 'Month')                                  AS month_name,
    EXTRACT(WEEK    FROM d)::INTEGER                     AS week_of_year,
    EXTRACT(DAY     FROM d)::INTEGER                     AS day_of_month,
    EXTRACT(DOW     FROM d)::INTEGER                     AS day_of_week,
    TO_CHAR(d, 'Day')                                    AS day_name,
    EXTRACT(DOW FROM d) IN (0, 6)                        AS is_weekend,
    d = DATE_TRUNC('month', d) + INTERVAL '1 month'
                             - INTERVAL '1 day'          AS is_month_end,
    EXTRACT(YEAR    FROM d)::INTEGER                     AS fiscal_year,
    EXTRACT(QUARTER FROM d)::INTEGER                     AS fiscal_quarter
FROM GENERATE_SERIES('2020-01-01'::DATE, '2027-12-31'::DATE, '1 day') AS d
ON CONFLICT (full_date) DO NOTHING;

-- ── Dimension: Customers (SCD Type 2) ────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dwh.dim_customers (
    customer_sk         SERIAL          PRIMARY KEY,       -- surrogate key
    customer_id         VARCHAR(36)     NOT NULL,          -- natural key
    email               VARCHAR(255),
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    full_name           VARCHAR(200) GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    city                VARCHAR(100),
    state               VARCHAR(50),
    country             VARCHAR(3),
    age_band            VARCHAR(10),
    kyc_status          VARCHAR(20),
    risk_rating         VARCHAR(10),
    -- SCD Type 2 columns
    valid_from          TIMESTAMP       NOT NULL,
    valid_to            TIMESTAMP,
    is_current          BOOLEAN         NOT NULL DEFAULT TRUE,
    _loaded_at          TIMESTAMP       NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_dim_customers_id      ON dwh.dim_customers(customer_id);
CREATE INDEX IF NOT EXISTS idx_dim_customers_current ON dwh.dim_customers(customer_id, is_current);

-- ── Dimension: Accounts (SCD Type 2) ─────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dwh.dim_accounts (
    account_sk          SERIAL          PRIMARY KEY,
    account_id          VARCHAR(36)     NOT NULL,
    customer_id         VARCHAR(36)     NOT NULL,
    account_number      VARCHAR(20),
    account_type        VARCHAR(20),
    currency            VARCHAR(3),
    status              VARCHAR(20),
    branch_code         VARCHAR(10),
    credit_limit        DECIMAL(18,2),
    opened_date         DATE,
    -- SCD Type 2
    balance             DECIMAL(18,2),   -- balance at valid_from time
    valid_from          TIMESTAMP       NOT NULL,
    valid_to            TIMESTAMP,
    is_current          BOOLEAN         NOT NULL DEFAULT TRUE,
    _loaded_at          TIMESTAMP       NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_dim_accounts_id      ON dwh.dim_accounts(account_id);
CREATE INDEX IF NOT EXISTS idx_dim_accounts_current ON dwh.dim_accounts(account_id, is_current);

-- ── Fact: Transactions ────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dwh.fact_transactions (
    transaction_sk      SERIAL          PRIMARY KEY,
    transaction_id      VARCHAR(36)     NOT NULL UNIQUE,
    account_sk          INTEGER         REFERENCES dwh.dim_accounts(account_sk),
    customer_sk         INTEGER         REFERENCES dwh.dim_customers(customer_sk),
    date_key            INTEGER         REFERENCES dwh.dim_date(date_key),
    transaction_type    VARCHAR(30),
    amount              DECIMAL(18,2),
    currency            VARCHAR(3),
    balance_after       DECIMAL(18,2),
    merchant_id         VARCHAR(36),
    merchant_name       VARCHAR(200),
    merchant_category   VARCHAR(100),
    channel             VARCHAR(20),
    status              VARCHAR(20),
    is_flagged          BOOLEAN,
    amount_band         VARCHAR(10),
    is_large_cash       BOOLEAN,
    is_round_amount     BOOLEAN,
    hour_of_day         INTEGER,
    created_at          TIMESTAMP,
    _loaded_at          TIMESTAMP       NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_fact_txn_account  ON dwh.fact_transactions(account_sk);
CREATE INDEX IF NOT EXISTS idx_fact_txn_customer ON dwh.fact_transactions(customer_sk);
CREATE INDEX IF NOT EXISTS idx_fact_txn_date     ON dwh.fact_transactions(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_txn_flagged  ON dwh.fact_transactions(is_flagged);
