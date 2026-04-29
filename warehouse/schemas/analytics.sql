-- ─────────────────────────────────────────────────────────────────────────────
-- Analytics Views — Ready for Power BI and SQL queries
-- ─────────────────────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS analytics;

-- ── Daily Transaction Volume & Value ─────────────────────────────────────────
CREATE OR REPLACE VIEW analytics.daily_transaction_kpis AS
SELECT
    dd.full_date,
    dd.year,
    dd.month,
    dd.month_name,
    dd.day_name,
    dd.is_weekend,
    ft.channel,
    ft.transaction_type,
    COUNT(ft.transaction_sk)            AS transaction_count,
    SUM(ft.amount)                      AS total_amount,
    AVG(ft.amount)                      AS avg_amount,
    COUNT(DISTINCT ft.account_sk)       AS unique_accounts,
    COUNT(DISTINCT ft.customer_sk)      AS unique_customers,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    ROUND(SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END)::DECIMAL
          / NULLIF(COUNT(*), 0) * 100, 2) AS flag_rate_pct
FROM dwh.fact_transactions ft
JOIN dwh.dim_date dd ON ft.date_key = dd.date_key
WHERE ft.status = 'completed'
GROUP BY dd.full_date, dd.year, dd.month, dd.month_name,
         dd.day_name, dd.is_weekend, ft.channel, ft.transaction_type;

-- ── Weekly Transaction Trend (WoW) ────────────────────────────────────────────
CREATE OR REPLACE VIEW analytics.weekly_transaction_trend AS
SELECT
    dd.year,
    dd.week_of_year,
    MIN(dd.full_date)                   AS week_start,
    COUNT(ft.transaction_sk)            AS transaction_count,
    SUM(ft.amount)                      AS total_amount,
    COUNT(DISTINCT ft.customer_sk)      AS unique_customers,
    LAG(COUNT(ft.transaction_sk)) OVER (ORDER BY dd.year, dd.week_of_year)
                                        AS prev_week_count,
    ROUND((COUNT(ft.transaction_sk)::DECIMAL -
           LAG(COUNT(ft.transaction_sk)) OVER (ORDER BY dd.year, dd.week_of_year))
          / NULLIF(LAG(COUNT(ft.transaction_sk))
            OVER (ORDER BY dd.year, dd.week_of_year), 0) * 100, 2) AS wow_growth_pct
FROM dwh.fact_transactions ft
JOIN dwh.dim_date dd ON ft.date_key = dd.date_key
WHERE ft.status = 'completed'
GROUP BY dd.year, dd.week_of_year;

-- ── Customer Lifetime Value ────────────────────────────────────────────────────
CREATE OR REPLACE VIEW analytics.customer_ltv AS
SELECT
    dc.customer_id,
    dc.full_name,
    dc.age_band,
    dc.country,
    dc.risk_rating,
    dc.kyc_status,
    COUNT(ft.transaction_sk)            AS total_transactions,
    SUM(ft.amount)                      AS lifetime_spend,
    AVG(ft.amount)                      AS avg_transaction_value,
    COUNT(DISTINCT ft.date_key)         AS active_days,
    MIN(dd.full_date)                   AS first_transaction_date,
    MAX(dd.full_date)                   AS last_transaction_date,
    CURRENT_DATE - MAX(dd.full_date)    AS days_since_last_txn,
    CASE
        WHEN SUM(ft.amount) > 50000 THEN 'premium'
        WHEN SUM(ft.amount) > 20000 THEN 'high_value'
        WHEN SUM(ft.amount) > 5000  THEN 'mid_value'
        ELSE 'standard'
    END                                 AS customer_segment,
    CASE
        WHEN CURRENT_DATE - MAX(dd.full_date) > 90 THEN 'high'
        WHEN CURRENT_DATE - MAX(dd.full_date) > 45 THEN 'medium'
        ELSE 'low'
    END                                 AS churn_risk
FROM dwh.fact_transactions ft
JOIN dwh.dim_customers dc ON ft.customer_sk = dc.customer_sk AND dc.is_current = TRUE
JOIN dwh.dim_date dd ON ft.date_key = dd.date_key
WHERE ft.status = 'completed'
GROUP BY dc.customer_id, dc.full_name, dc.age_band,
         dc.country, dc.risk_rating, dc.kyc_status;

-- ── Fraud Dashboard ────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW analytics.fraud_dashboard AS
SELECT
    dd.full_date,
    da.account_type,
    da.branch_code,
    ft.channel,
    ft.merchant_category,
    COUNT(ft.transaction_sk)            AS total_transactions,
    SUM(CASE WHEN ft.is_flagged THEN 1 ELSE 0 END) AS flagged_count,
    SUM(CASE WHEN ft.is_large_cash THEN 1 ELSE 0 END) AS large_cash_count,
    SUM(CASE WHEN ft.is_round_amount THEN 1 ELSE 0 END) AS round_amount_count,
    SUM(CASE WHEN ft.hour_of_day BETWEEN 1 AND 4 THEN 1 ELSE 0 END) AS off_hours_count,
    SUM(ft.amount)                      AS total_amount,
    SUM(CASE WHEN ft.is_flagged THEN ft.amount ELSE 0 END) AS flagged_amount
FROM dwh.fact_transactions ft
JOIN dwh.dim_accounts  da ON ft.account_sk  = da.account_sk  AND da.is_current = TRUE
JOIN dwh.dim_date      dd ON ft.date_key    = dd.date_key
WHERE ft.status = 'completed'
GROUP BY dd.full_date, da.account_type, da.branch_code,
         ft.channel, ft.merchant_category;

-- ── Channel Mix ───────────────────────────────────────────────────────────────
CREATE OR REPLACE VIEW analytics.channel_mix AS
SELECT
    dd.year,
    dd.month,
    ft.channel,
    COUNT(ft.transaction_sk)            AS transaction_count,
    SUM(ft.amount)                      AS total_amount,
    ROUND(COUNT(ft.transaction_sk)::DECIMAL
          / SUM(COUNT(ft.transaction_sk)) OVER (PARTITION BY dd.year, dd.month)
          * 100, 2)                     AS channel_share_pct
FROM dwh.fact_transactions ft
JOIN dwh.dim_date dd ON ft.date_key = dd.date_key
WHERE ft.status = 'completed'
GROUP BY dd.year, dd.month, ft.channel;
