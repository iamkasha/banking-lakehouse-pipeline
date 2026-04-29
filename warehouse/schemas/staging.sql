-- ─────────────────────────────────────────────────────────────────────────────
-- Staging Schema — Raw Gold data loaded from Delta Lake
-- Truncated and reloaded on each pipeline run
-- ─────────────────────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS staging;

DROP TABLE IF EXISTS staging.transactions;
CREATE TABLE staging.transactions (
    transaction_id      VARCHAR(36),
    account_id          VARCHAR(36),
    transaction_type    VARCHAR(30),
    amount              DECIMAL(18,2),
    currency            VARCHAR(3),
    balance_after       DECIMAL(18,2),
    merchant_id         VARCHAR(36),
    merchant_name       VARCHAR(200),
    merchant_category   VARCHAR(100),
    channel             VARCHAR(20),
    reference_number    VARCHAR(50),
    status              VARCHAR(20),
    is_flagged          INTEGER,
    amount_band         VARCHAR(10),
    is_large_cash       BOOLEAN,
    is_round_amount     BOOLEAN,
    hour_of_day         INTEGER,
    tx_date             DATE,
    tx_year             INTEGER,
    tx_month            INTEGER,
    created_at          TIMESTAMP,
    _processed_at       TIMESTAMP
);

DROP TABLE IF EXISTS staging.accounts_history;
CREATE TABLE staging.accounts_history (
    account_id          VARCHAR(36),
    customer_id         VARCHAR(36),
    account_number      VARCHAR(20),
    account_type        VARCHAR(20),
    balance             DECIMAL(18,2),
    credit_limit        DECIMAL(18,2),
    currency            VARCHAR(3),
    status              VARCHAR(20),
    opened_date         DATE,
    branch_code         VARCHAR(10),
    valid_from          TIMESTAMP,
    valid_to            TIMESTAMP,
    is_current          BOOLEAN,
    _processed_at       TIMESTAMP
);

DROP TABLE IF EXISTS staging.customers;
CREATE TABLE staging.customers (
    customer_id         VARCHAR(36),
    email               VARCHAR(255),
    first_name          VARCHAR(100),
    last_name           VARCHAR(100),
    phone               VARCHAR(20),
    date_of_birth       DATE,
    city                VARCHAR(100),
    state               VARCHAR(50),
    country             VARCHAR(3),
    kyc_status          VARCHAR(20),
    risk_rating         VARCHAR(10),
    age                 INTEGER,
    age_band            VARCHAR(10),
    created_at          TIMESTAMP,
    updated_at          TIMESTAMP,
    _processed_at       TIMESTAMP
);

DROP TABLE IF EXISTS staging.daily_transaction_summary;
CREATE TABLE staging.daily_transaction_summary (
    tx_date             DATE,
    channel             VARCHAR(20),
    transaction_type    VARCHAR(30),
    currency            VARCHAR(3),
    transaction_count   BIGINT,
    total_amount        DECIMAL(18,2),
    avg_amount          DECIMAL(18,2),
    max_amount          DECIMAL(18,2),
    unique_accounts     BIGINT,
    flagged_count       BIGINT,
    large_cash_count    BIGINT,
    round_amount_count  BIGINT,
    flag_rate_pct       DECIMAL(5,2),
    _processed_at       TIMESTAMP
);

DROP TABLE IF EXISTS staging.fraud_indicators;
CREATE TABLE staging.fraud_indicators (
    account_id          VARCHAR(36),
    tx_date             DATE,
    daily_tx_count      BIGINT,
    daily_amount        DECIMAL(18,2),
    flagged_count       BIGINT,
    velocity_spikes     BIGINT,
    large_cash_count    BIGINT,
    off_hours_count     BIGINT,
    round_amounts       BIGINT,
    risk_score          INTEGER,
    risk_tier           VARCHAR(10),
    _processed_at       TIMESTAMP
);

DROP TABLE IF EXISTS staging.customer_360;
CREATE TABLE staging.customer_360 (
    customer_id             VARCHAR(36),
    risk_rating             VARCHAR(10),
    kyc_status              VARCHAR(20),
    age_band                VARCHAR(10),
    country                 VARCHAR(3),
    total_transactions      BIGINT,
    total_spend             DECIMAL(18,2),
    avg_transaction_value   DECIMAL(18,2),
    account_count           BIGINT,
    first_transaction_date  DATE,
    last_transaction_date   DATE,
    merchant_diversity      BIGINT,
    total_flagged           BIGINT,
    days_active             INTEGER,
    customer_segment        VARCHAR(20),
    churn_risk              VARCHAR(10),
    _processed_at           TIMESTAMP
);

DROP TABLE IF EXISTS staging.aml_alerts;
CREATE TABLE staging.aml_alerts (
    transaction_id      VARCHAR(36),
    account_id          VARCHAR(36),
    tx_date             DATE,
    amount              DECIMAL(18,2),
    transaction_type    VARCHAR(30),
    channel             VARCHAR(20),
    daily_total         DECIMAL(18,2),
    daily_tx_count      BIGINT,
    is_structuring      BOOLEAN,
    is_large_deposit    BOOLEAN,
    is_rapid_movement   BOOLEAN,
    is_flagged          INTEGER,
    alert_type          VARCHAR(20),
    _processed_at       TIMESTAMP
);
