-- Staging: Customers

{{ config(materialized='view') }}

SELECT
    customer_id,
    LOWER(email)                            AS email,
    INITCAP(first_name)                     AS first_name,
    INITCAP(last_name)                      AS last_name,
    INITCAP(first_name) || ' ' ||
    INITCAP(last_name)                      AS full_name,
    phone,
    date_of_birth::DATE                     AS date_of_birth,
    city,
    state,
    UPPER(country)                          AS country,
    LOWER(kyc_status)                       AS kyc_status,
    LOWER(risk_rating)                      AS risk_rating,
    age::INTEGER                            AS age,
    age_band,
    created_at::TIMESTAMP                   AS created_at,
    updated_at::TIMESTAMP                   AS updated_at,
    _processed_at
FROM staging.customers
WHERE customer_id IS NOT NULL
  AND email IS NOT NULL
