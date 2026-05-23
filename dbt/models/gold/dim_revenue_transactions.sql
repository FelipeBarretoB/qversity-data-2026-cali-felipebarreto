{{ config(materialized='view', schema='gold') }}

-- Reference to silver models using native dbt ref function
WITH transactions_base AS (
    SELECT * FROM {{ ref('transactions') }}
),


-- Aggregate data to generate clean trends over time, categories, and channels
daily_revenue_metrics AS (
    SELECT
        transaction_date,
        category,
        channel,
        transaction_type,
        currency,
        account_id,
        
        -- Volume & Value Metrics
        COUNT(DISTINCT transaction_id) AS total_transaction_volume,
        SUM(COALESCE(amount_usd, 0.0)) AS total_transaction_value_usd,
        
        -- Success vs Failure Rates Calculations
        SUM(CASE WHEN transaction_status = 'completed' THEN 1 ELSE 0 END) AS successful_transactions_count,
        SUM(CASE WHEN transaction_status IN ('failed', 'declined', 'reversed') THEN 1 ELSE 0 END) AS failed_transactions_count,
        
        -- Revenue-generating fees calculation (if fees are recorded as a type or category)
        SUM(CASE WHEN transaction_type = 'fee' THEN COALESCE(amount_usd, 0.0) ELSE 0.0 END) AS direct_fee_revenue_usd
        
    FROM transactions_base
    WHERE category IS NOT NULL AND channel IS NOT NULL AND transaction_type IS NOT NULL
    GROUP BY 1, 2, 3, 4, 5, 6
),

account AS (
    SELECT 
        customer_id,
        account_id,
        account_type,
        status
    FROM {{ ref('accounts') }}
    WHERE account_id IS NOT NULL
),

-- Calculate trends, average ticket sizes, and failure percentages
final_metrics AS (
    SELECT
        transaction_date,
        category,
        channel,
        transaction_type,
        currency AS original_currency,
        a.customer_id,
        a.account_type,
        
        -- Value and Volume
        total_transaction_volume,
        total_transaction_value_usd,
        
        -- Average Ticket Size (Value / Volume)
        CASE 
            WHEN total_transaction_volume > 0 
            THEN CAST(total_transaction_value_usd / total_transaction_volume AS DOUBLE PRECISION)
            ELSE 0.0 
        END AS avg_ticket_size_usd,
        
        -- Failure Rate (Failed / Total Volume)
        CASE 
            WHEN total_transaction_volume > 0 
            THEN CAST((failed_transactions_count * 100.0) / total_transaction_volume AS DOUBLE PRECISION)
            ELSE 0.0 
        END AS failure_rate_percentage,
        CAST(TO_CHAR(transaction_date, 'Day') AS VARCHAR(10)) AS day_of_week_name,
        successful_transactions_count,
        failed_transactions_count,
        direct_fee_revenue_usd

    FROM daily_revenue_metrics
    LEFT JOIN account a ON daily_revenue_metrics.account_id = a.account_id
)

SELECT * FROM final_metrics
