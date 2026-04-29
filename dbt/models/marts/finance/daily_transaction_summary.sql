-- Mart: daily_transaction_summary
-- Pre-aggregated daily KPIs — primary Power BI data source

{{ config(materialized='table') }}

SELECT
    tx_date,
    tx_year,
    tx_month,
    channel,
    transaction_type,
    currency,
    COUNT(transaction_id)                   AS transaction_count,
    SUM(amount)                             AS total_amount,
    AVG(amount)                             AS avg_amount,
    MAX(amount)                             AS max_amount,
    MIN(amount)                             AS min_amount,
    COUNT(DISTINCT account_id)              AS unique_accounts,
    COUNT(DISTINCT customer_id)             AS unique_customers,
    SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)       AS flagged_count,
    SUM(CASE WHEN is_large_cash THEN 1 ELSE 0 END)    AS large_cash_count,
    SUM(CASE WHEN is_round_amount THEN 1 ELSE 0 END)  AS round_amount_count,
    ROUND(SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)::DECIMAL
          / NULLIF(COUNT(*), 0) * 100, 2)             AS flag_rate_pct,
    -- WoW growth (calculated in dbt, referenced in Power BI)
    LAG(COUNT(transaction_id)) OVER (
        PARTITION BY channel, transaction_type
        ORDER BY tx_date
    )                                                  AS prev_day_count,
    ROUND((COUNT(transaction_id)::DECIMAL - LAG(COUNT(transaction_id)) OVER (
        PARTITION BY channel, transaction_type ORDER BY tx_date))
        / NULLIF(LAG(COUNT(transaction_id)) OVER (
            PARTITION BY channel, transaction_type ORDER BY tx_date), 0) * 100, 2
    )                                                  AS dod_growth_pct
FROM {{ ref('fct_transactions') }}
WHERE status = 'completed'
GROUP BY tx_date, tx_year, tx_month, channel, transaction_type, currency
