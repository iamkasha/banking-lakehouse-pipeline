-- Mart: fraud_signals
-- Per-account daily fraud risk scoring for the Risk dashboard in Power BI

{{ config(materialized='table') }}

WITH daily_account_stats AS (
    SELECT
        account_id,
        customer_id,
        tx_date,
        COUNT(transaction_id)                           AS daily_tx_count,
        SUM(amount)                                     AS daily_amount,
        SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)     AS flagged_count,
        SUM(CASE WHEN is_large_cash THEN 1 ELSE 0 END)  AS large_cash_count,
        SUM(CASE WHEN is_round_amount THEN 1 ELSE 0 END) AS round_amount_count,
        SUM(CASE WHEN hour_of_day BETWEEN 1 AND 4 THEN 1 ELSE 0 END) AS off_hours_count,
        SUM(CASE WHEN amount > AVG(amount) OVER (PARTITION BY account_id)
                 * 5 THEN 1 ELSE 0 END)                 AS velocity_spikes
    FROM {{ ref('fct_transactions') }}
    WHERE status = 'completed'
    GROUP BY account_id, customer_id, tx_date
),

scored AS (
    SELECT
        *,
        -- Weighted risk score
        flagged_count    * 3 +
        velocity_spikes  * 2 +
        large_cash_count * 2 +
        off_hours_count        AS risk_score
    FROM daily_account_stats
)

SELECT
    s.*,
    c.full_name,
    c.risk_rating,
    c.country,
    a.account_type,
    a.branch_code,
    CASE
        WHEN s.risk_score >= 10 THEN 'critical'
        WHEN s.risk_score >= 5  THEN 'high'
        WHEN s.risk_score >= 2  THEN 'medium'
        ELSE                         'low'
    END                                                 AS risk_tier
FROM scored s
LEFT JOIN {{ ref('stg_customers') }} c ON s.customer_id = c.customer_id
LEFT JOIN {{ ref('stg_accounts') }}  a
    ON s.account_id = a.account_id AND a.is_current = TRUE
