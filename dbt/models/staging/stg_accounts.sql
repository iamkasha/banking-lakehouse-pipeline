-- Staging: Accounts (current snapshot only)
-- SCD Type 2 — only is_current = true rows for dimensional joins

{{ config(materialized='view') }}

SELECT
    account_id,
    customer_id,
    account_number,
    LOWER(account_type)                     AS account_type,
    balance::DECIMAL(18,2)                  AS balance,
    credit_limit::DECIMAL(18,2)             AS credit_limit,
    UPPER(currency)                         AS currency,
    LOWER(status)                           AS status,
    branch_code,
    opened_date::DATE                       AS opened_date,
    valid_from::TIMESTAMP                   AS valid_from,
    valid_to::TIMESTAMP                     AS valid_to,
    is_current::BOOLEAN                     AS is_current,
    _processed_at
FROM staging.accounts_history
WHERE account_id IS NOT NULL
