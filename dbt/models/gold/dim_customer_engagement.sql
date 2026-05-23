{{ config(
    materialized='view',
    schema='gold'
) }}

-- Reference to silver models using native dbt ref function
WITH customers_base AS (
    SELECT
        customer_id,
        registration_date,
        customer_age,
        age_bucket,
        gender,
        kyc_status,
        customer_status,
        customer_segment
    FROM {{ ref('customers') }}
    WHERE customer_status IS NOT NULL
),

digital_engagement_base AS (
    SELECT
        customer_id,
        mobile_app_registered,
        web_banking_registered,
        last_login_date,
        avg_monthly_logins,
        preferred_channel,
        push_notifications,
        paperless_statements
    FROM {{ ref('digital_engagement') }}
)

-- Consolidate acquisition history alongside digital behavior vectors
SELECT
    c.customer_id,
    c.customer_segment,
    c.customer_status,
    c.gender,
    
    -- 1. Acquisition Trends Fields (Time Series Dimensions)
    c.registration_date,
    CAST(EXTRACT(YEAR FROM c.registration_date) AS INTEGER) AS acquisition_year,
    CAST(EXTRACT(MONTH FROM c.registration_date) AS INTEGER) AS acquisition_month,
    -- Creates a standard YYYY-MM cohort string for cohort analysis charts
    CAST(TO_CHAR(c.registration_date, 'YYYY-MM') AS VARCHAR(7)) AS acquisition_cohort,
    
    -- 2. Age Distribution Fields
    c.customer_age,
    c.age_bucket,
    
    -- 3. KYC Status Metrics
    COALESCE(c.kyc_status, 'unknown') AS kyc_status,
    CASE 
        WHEN LOWER(c.kyc_status) = 'verified' THEN 1 
        ELSE 0 
    END AS is_kyc_verified_flag,
    
    -- 4. Digital Adoption Metrics
    COALESCE(de.mobile_app_registered, FALSE) AS is_mobile_app_registered,
    COALESCE(de.web_banking_registered, FALSE) AS is_web_banking_registered,
    COALESCE(de.push_notifications, FALSE) AS has_push_notifications_enabled,
    COALESCE(de.paperless_statements, FALSE) AS has_paperless_statements_enabled,
    COALESCE(de.avg_monthly_logins, 0.0) AS avg_monthly_logins,
    
    -- Composite digital adoption classifier for dashboard segmentation
    CASE
        WHEN de.mobile_app_registered = TRUE AND de.web_banking_registered = TRUE THEN 'Omnichannel User'
        WHEN de.mobile_app_registered = TRUE THEN 'Mobile Only User'
        WHEN de.web_banking_registered = TRUE THEN 'Web Only User'
        ELSE 'Unregistered / Offline'
    END AS digital_adoption_segment,
    
    -- 5. Preferred Channels Fields
    COALESCE(LOWER(TRIM(de.preferred_channel)), 'unspecified') AS preferred_engagement_channel,
    de.last_login_date

FROM customers_base c
LEFT JOIN digital_engagement_base de ON c.customer_id = de.customer_id
