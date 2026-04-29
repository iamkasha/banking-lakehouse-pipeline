-- Mart: fact_transactions
-- Enriched transaction fact table joining dimensions

{{ config(materialized='table') }}

SELECT
    t.transaction_id,
    t.account_id,
    a.customer_id,
    t.transaction_type,
    t.amount,
    t.currency,
    t.balance_after,
    t.merchant_id,
    t.merchant_name,
    t.merchant_category,
    t.channel,
    t.status,
    t.is_flagged,
    t.amount_band,
    t.is_large_cash,
    t.is_round_amount,
    t.hour_of_day,
    t.tx_date,
    t.tx_year,
    t.tx_month,
    a.account_type,
    a.branch_code,
    a.balance                               AS account_balance_at_snapshot,
    c.full_name                             AS customer_name,
    c.age_band,
    c.country,
    c.risk_rating,
    c.kyc_status,
    -- Derived risk flags
    CASE
        WHEN t.is_flagged AND c.risk_rating = 'high' THEN 'critical'
        WHEN t.is_flagged THEN 'high'
        WHEN t.is_large_cash THEN 'medium'
        ELSE 'normal'
    END                                     AS combined_risk_level,
    t.created_at,
    t._processed_at
FROM {{ ref('stg_transactions') }} t
LEFT JOIN {{ ref('stg_accounts') }}  a
    ON t.account_id = a.account_id AND a.is_current = TRUE
LEFT JOIN {{ ref('stg_customers') }} c
    ON a.customer_id = c.customer_id
