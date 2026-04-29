-- Mart: customer_360
-- Full customer view for Power BI Customer Analytics dashboard
-- Includes: spend, CLV, churn risk, segment, account summary

{{ config(materialized='table') }}

WITH customer_txn_summary AS (
    SELECT
        customer_id,
        COUNT(transaction_id)                           AS total_transactions,
        SUM(amount)                                     AS lifetime_spend,
        AVG(amount)                                     AS avg_transaction_value,
        COUNT(DISTINCT account_id)                      AS account_count,
        COUNT(DISTINCT merchant_category)               AS merchant_diversity,
        MIN(tx_date)                                    AS first_transaction_date,
        MAX(tx_date)                                    AS last_transaction_date,
        SUM(CASE WHEN is_flagged THEN 1 ELSE 0 END)     AS flagged_transactions,
        SUM(CASE WHEN channel = 'mobile' THEN 1 ELSE 0 END) AS mobile_transactions,
        SUM(CASE WHEN channel = 'online' THEN 1 ELSE 0 END) AS online_transactions
    FROM {{ ref('fct_transactions') }}
    WHERE status = 'completed'
    GROUP BY customer_id
)

SELECT
    c.customer_id,
    c.full_name,
    c.email,
    c.age,
    c.age_band,
    c.country,
    c.kyc_status,
    c.risk_rating,
    c.created_at                                        AS customer_since,

    -- Transaction metrics
    t.total_transactions,
    t.lifetime_spend,
    t.avg_transaction_value,
    t.account_count,
    t.merchant_diversity,
    t.first_transaction_date,
    t.last_transaction_date,
    t.flagged_transactions,
    t.mobile_transactions,
    t.online_transactions,

    -- Derived
    t.last_transaction_date - t.first_transaction_date  AS days_as_customer,
    CURRENT_DATE - t.last_transaction_date              AS days_since_last_txn,
    ROUND(t.mobile_transactions::DECIMAL
          / NULLIF(t.total_transactions, 0) * 100, 1)   AS digital_adoption_pct,

    -- Segmentation
    CASE
        WHEN t.lifetime_spend > 50000 THEN 'premium'
        WHEN t.lifetime_spend > 20000 THEN 'high_value'
        WHEN t.lifetime_spend > 5000  THEN 'mid_value'
        ELSE 'standard'
    END                                                 AS customer_segment,

    -- Churn risk
    CASE
        WHEN CURRENT_DATE - t.last_transaction_date > 90 THEN 'high'
        WHEN CURRENT_DATE - t.last_transaction_date > 45 THEN 'medium'
        ELSE 'low'
    END                                                 AS churn_risk,

    -- Predicted Annual CLV (simplified: avg monthly spend × 12)
    ROUND(t.lifetime_spend
          / NULLIF(t.last_transaction_date - t.first_transaction_date, 0)
          * 365, 2)                                     AS predicted_annual_clv

FROM {{ ref('stg_customers') }} c
LEFT JOIN customer_txn_summary t ON c.customer_id = t.customer_id
