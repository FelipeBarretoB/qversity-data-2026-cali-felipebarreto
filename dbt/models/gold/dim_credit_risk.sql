{{ config(
    materialized='view',
    schema='gold'
) }}

-- Reference to silver models using native dbt ref function
WITH customers_base AS (
    SELECT 
        customer_id,
        customer_segment,
        customer_status,
        analytical_risk_profile
    FROM {{ ref('customers') }}
    WHERE customer_status IS NOT NULL
),

loans_base AS (
    SELECT
        customer_id,
        loan_id,
        loan_type,
        currency,
        principal_usd,
        outstanding_balance_usd,
        interest_rate,
        term_months,
        loan_status,
        days_past_due   
    FROM {{ ref('loans') }}
    WHERE days_past_due IS NOT NULL AND loan_status IS NOT NULL
),

credit_bureau_base AS (
    SELECT
        customer_id,
        credit_score,
        utilization_pct,
        bankruptcy_flag,
        late_payments_12m   
    FROM {{ ref('credit_info') }}
    WHERE credit_score IS NOT NULL AND utilization_pct IS NOT NULL
),

-- Combine active loan contracts with customer demographics and credit bureau risk metrics
risk_portfolio_matrix AS (
    SELECT
        l.loan_id,
        l.customer_id,
        c.customer_segment,
        c.customer_status,
        c.analytical_risk_profile,
        
        -- Loan Portfolio Composition Attributes
        l.loan_type,
        l.loan_status,
        l.principal_usd,
        l.outstanding_balance_usd,
        l.interest_rate,
        l.term_months,
        
        -- Credit Score Distribution Columns
        cb.credit_score,
        CASE 
            WHEN cb.credit_score IS NULL THEN 'No Bureau Data'
            WHEN cb.credit_score >= 740 THEN 'Excellent (740-850)'
            WHEN cb.credit_score >= 670 THEN 'Good (670-739)'
            WHEN cb.credit_score >= 580 THEN 'Fair (580-669)'
            ELSE 'Poor (300-579)'
        END AS credit_score_tier,
        
        -- Credit Utilization Metrics (Utilization vs Delinquency profiling)
        COALESCE(cb.utilization_pct, 0.0) AS credit_utilization_pct,
        COALESCE(cb.bankruptcy_flag, FALSE) AS has_bankruptcy_flag,
        COALESCE(cb.late_payments_12m, 0.0) AS bureau_late_payments_12m,

        CAST(
            COALESCE(l.outstanding_balance_usd, 0.0) * (COALESCE(l.interest_rate, 0.0) / 100.0)
        AS DOUBLE PRECISION) AS estimated_annual_interest_income_usd,
        
        -- Internal Delinquency & Days Past Due Tracking
        l.days_past_due,
        CASE 
            WHEN l.days_past_due = 0 THEN '01 - Current'
            WHEN l.days_past_due <= 30 THEN '02 - Grace Period (1-30 DPD)'
            WHEN l.days_past_due <= 60 THEN '03 - Early Stage (31-60 DPD)'
            WHEN l.days_past_due <= 90 THEN '04 - Mid Stage (61-90 DPD)'
            ELSE '05 - Non-Performing Asset (91+ DPD)'
        END AS delinquency_dpd_bucket,
        
        -- Flag to quickly filter delinquent loans in BI dashboards
        CASE WHEN l.days_past_due > 0 THEN 1 ELSE 0 END AS is_delinquent_flag

    FROM loans_base l
    INNER JOIN customers_base c ON l.customer_id = c.customer_id
    LEFT JOIN credit_bureau_base cb ON l.customer_id = cb.customer_id
)

SELECT * FROM risk_portfolio_matrix
