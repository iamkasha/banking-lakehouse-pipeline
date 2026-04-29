-- Staging: Transactions
-- Typed, cleaned view from staging.transactions
-- Source: Gold Delta → warehouse staging load

{{ config(materialized='view') }}

SELECT
    transaction_id,
    account_id,
    transaction_type,
    amount::DECIMAL(18,2)                   AS amount,
    currency,
    balance_after::DECIMAL(18,2)            AS balance_after,
    merchant_id,
    merchant_name,
    merchant_category,
    channel,
    reference_number,
    LOWER(status)                           AS status,
    is_flagged::BOOLEAN                     AS is_flagged,
    amount_band,
    is_large_cash::BOOLEAN                  AS is_large_cash,
    is_round_amount::BOOLEAN                AS is_round_amount,
    hour_of_day::INTEGER                    AS hour_of_day,
    tx_date::DATE                           AS tx_date,
    tx_year::INTEGER                        AS tx_year,
    tx_month::INTEGER                       AS tx_month,
    created_at::TIMESTAMP                   AS created_at,
    _processed_at
FROM staging.transactions
WHERE transaction_id IS NOT NULL
  AND amount > 0
