-- Create bronze schema
CREATE SCHEMA IF NOT EXISTS bronze;

-- Create raw_fintech_data table
CREATE TABLE IF NOT EXISTS bronze.raw_fintech_data (
    id SERIAL PRIMARY KEY,
    data JSONB NOT NULL,
    load_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index for better query performance
CREATE INDEX IF NOT EXISTS idx_raw_fintech_load_timestamp 
ON bronze.raw_fintech_data(load_timestamp DESC);

-- Create Silver schema (flattened, cleaned data)
CREATE SCHEMA IF NOT EXISTS silver;

-- SILVER STAGING LAYER TABLES (created by PySpark flatten job)

-- TABLE: ACCOUNTS
CREATE TABLE IF NOT EXISTS silver.stg_accounts (
    record_id INT,
    customer_id VARCHAR(255),
    account_id VARCHAR(255),
    account_type VARCHAR(100),
    currency VARCHAR(10),
    balance DOUBLE PRECISION,
    credit_limit DOUBLE PRECISION,
    interest_rate DOUBLE PRECISION,
    opened_date VARCHAR(50),
    status VARCHAR(50),
    branch_code VARCHAR(50),
    load_timestamp TIMESTAMP
);

-- TABLE: CREDIT_INFO
CREATE TABLE IF NOT EXISTS silver.stg_credit_info (
    record_id INT,
    customer_id VARCHAR(255),
    credit_score DOUBLE PRECISION,
    currency VARCHAR(10),
    utilization_pct DOUBLE PRECISION,
    total_limit DOUBLE PRECISION,
    total_used DOUBLE PRECISION,
    num_credit_accounts DOUBLE PRECISION,
    oldest_account_age_months DOUBLE PRECISION,
    late_payments_12m DOUBLE PRECISION,
    inquiries_6m DOUBLE PRECISION,
    bankruptcy_flag TEXT, -- Maps 'object' (strings/mixed data types)
    load_timestamp TIMESTAMP
);

-- TABLE: CUSTOMERS
CREATE TABLE IF NOT EXISTS silver.stg_customers (
    record_id INT,
    customer_id VARCHAR(255),
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    email VARCHAR(255),
    phone_number VARCHAR(50),
    date_of_birth VARCHAR(50),
    gender VARCHAR(50),
    nationality VARCHAR(100),
    city VARCHAR(100),
    country VARCHAR(100),
    address TEXT,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    registration_date VARCHAR(50),
    kyc_status VARCHAR(50),
    risk_score DOUBLE PRECISION,
    customer_segment VARCHAR(100),
    relationship_manager VARCHAR(255),
    status VARCHAR(50),
    load_timestamp TIMESTAMP
);

-- TABLE: DIGITAL_ENGAGEMENT
CREATE TABLE IF NOT EXISTS silver.stg_digital_engagement (
    record_id INT,
    customer_id VARCHAR(255),
    mobile_app_registered BOOLEAN, -- Maps 'bool'
    web_banking_registered BOOLEAN,   -- Maps 'bool'
    last_login_date VARCHAR(50),
    avg_monthly_logins DOUBLE PRECISION,
    preferred_channel VARCHAR(100),
    push_notifications TEXT,       -- Maps 'object'
    paperless_statements TEXT,     -- Maps 'object'
    load_timestamp TIMESTAMP
);

-- TABLE: LOANS
CREATE TABLE IF NOT EXISTS silver.stg_loans (
    record_id INT,
    customer_id VARCHAR(255),
    loan_id VARCHAR(255),
    type VARCHAR(100),
    currency VARCHAR(10),
    principal DOUBLE PRECISION,
    outstanding_balance DOUBLE PRECISION,
    interest_rate DOUBLE PRECISION,
    term_months DOUBLE PRECISION,
    monthly_payment DOUBLE PRECISION,
    start_date VARCHAR(50),
    end_date VARCHAR(50),
    status VARCHAR(50),
    days_past_due DOUBLE PRECISION,
    collateral_type VARCHAR(255),
    load_timestamp TIMESTAMP
);

-- TABLE: TRANSACTIONS (Note: 'amount' comes as str/object in requirements)
CREATE TABLE IF NOT EXISTS silver.stg_transactions (
    record_id INT,
    customer_id VARCHAR(255),
    transaction_id VARCHAR(255),
    account_id VARCHAR(255),
    date VARCHAR(50),
    amount VARCHAR(255), -- KEPT AS VARCHAR because your requirement states it is a string ('str')
    currency VARCHAR(10),
    type VARCHAR(100),
    category VARCHAR(100),
    merchant VARCHAR(255),
    channel VARCHAR(100),
    status VARCHAR(50),
    description TEXT,
    load_timestamp TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_stg_accounts_cust ON silver.stg_accounts(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_credit_cust ON silver.stg_credit_info(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_cust_id ON silver.stg_customers(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_digital_cust ON silver.stg_digital_engagement(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_loans_cust ON silver.stg_loans(customer_id);
CREATE INDEX IF NOT EXISTS idx_stg_trans_acc ON silver.stg_transactions(account_id);


-- SILVER FINAL LAYER TABLES (created by DBT)

-- Customers: Main customer attributes (LEVEL 1 - flat)
CREATE TABLE IF NOT EXISTS silver.customers (
    record_id INTEGER,
    customer_id VARCHAR(255),
    first_name VARCHAR(255),
    last_name VARCHAR(255),
    email VARCHAR(255),
    phone_number VARCHAR(255),
    date_of_birth DATE,
    customer_age INTEGER,
    age_bucket VARCHAR(50),
    gender VARCHAR(20),
    nationality VARCHAR(255),
    city VARCHAR(255),
    country VARCHAR(255),
    customer_address VARCHAR(255),
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    registration_date DATE,
    customer_tenure_years INTEGER,
    kyc_status VARCHAR(255),
    risk_score DOUBLE PRECISION,
    customer_segment VARCHAR(100),
    relationship_manager VARCHAR(255),
    customer_status VARCHAR(50),
    analytical_risk_profile VARCHAR(50),
    marketing_priority_segment VARCHAR(50),
    load_timestamp TIMESTAMP
);

-- Accounts: Array of customer accounts (LEVEL 2A - exploded)
CREATE TABLE IF NOT EXISTS silver.accounts (
    customer_id VARCHAR(255),
    account_id VARCHAR(255),
    account_type VARCHAR(255),
    currency VARCHAR(255),
    balance DOUBLE PRECISION,
    credit_limit DOUBLE PRECISION,
    interest_rate DOUBLE PRECISION,
    opened_date DATE,
    status VARCHAR(100),
    branch_code VARCHAR(255),
    balance_usd DOUBLE PRECISION,
    credit_limit_usd DOUBLE PRECISION
);

-- Transactions: Array of customer transactions (LEVEL 2B - exploded)
CREATE TABLE IF NOT EXISTS silver.transactions (
    transaction_id VARCHAR(255),
    account_id VARCHAR(255),
    transaction_date DATE,
    amount DOUBLE PRECISION,
    currency VARCHAR(255),
    transaction_type VARCHAR(100),
    category VARCHAR(255),
    merchant VARCHAR(255),
    channel VARCHAR(255),
    transaction_status VARCHAR(255),
    transaction_description VARCHAR(255),
    amount_usd DOUBLE PRECISION
);


-- Loans: Array of customer loans (LEVEL 2C - exploded)
CREATE TABLE IF NOT EXISTS silver.loans (
    customer_id VARCHAR(255),
    loan_id VARCHAR(255),
    loan_type VARCHAR(255),
    currency VARCHAR(255),
    principal DOUBLE PRECISION,
    outstanding_balance DOUBLE PRECISION,
    interest_rate DOUBLE PRECISION,
    term_months DOUBLE PRECISION,
    monthly_payment DOUBLE PRECISION,
    start_date DATE,
    end_date DATE,
    loan_status VARCHAR(255),
    days_past_due DOUBLE PRECISION,
    collateral_type VARCHAR(255),
    principal_usd DOUBLE PRECISION,
    outstanding_balance_usd DOUBLE PRECISION,
    monthly_payment_usd DOUBLE PRECISION
);


-- Credit Info: Credit details object (LEVEL 3A - nested object)
CREATE TABLE IF NOT EXISTS silver.credit_info (
    customer_id VARCHAR(255),
    currency VARCHAR(255),
    utilization_pct DOUBLE PRECISION,
    total_limit DOUBLE PRECISION,
    total_used DOUBLE PRECISION,
    num_credit_accounts DOUBLE PRECISION,
    oldest_account_age_months DOUBLE PRECISION,
    late_payments_12m DOUBLE PRECISION,
    inquiries_6m DOUBLE PRECISION,
    bankruptcy_flag BOOLEAN,
    credit_score DOUBLE PRECISION,
    total_limit_usd DOUBLE PRECISION,
    total_used_usd DOUBLE PRECISION
);


-- Digital Engagement: Digital behavior object (LEVEL 3B - nested object)
CREATE TABLE IF NOT EXISTS silver.digital_engagement (
    customer_id VARCHAR(255),
    mobile_app_registered BOOLEAN,
    web_banking_registered BOOLEAN,
    last_login_date DATE,
    avg_monthly_logins DOUBLE PRECISION,
    preferred_channel VARCHAR(255),
    push_notifications BOOLEAN,
    paperless_statements BOOLEAN
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_customers_customer_id ON silver.customers(customer_id);
CREATE INDEX IF NOT EXISTS idx_accounts_account_id ON silver.accounts(account_id);
CREATE INDEX IF NOT EXISTS idx_accounts_customer_id ON silver.accounts(customer_id);
CREATE INDEX IF NOT EXISTS idx_transactions_account_id ON silver.transactions(account_id);
CREATE INDEX IF NOT EXISTS idx_loans_customer_id ON silver.loans(customer_id);

CREATE INDEX IF NOT EXISTS idx_transactions_date ON silver.transactions(transaction_date);

CREATE INDEX IF NOT EXISTS idx_transactions_account_status ON silver.transactions(account_id, transaction_status);

CREATE INDEX IF NOT EXISTS idx_credit_info_customer_id ON silver.credit_info(customer_id);
CREATE INDEX IF NOT EXISTS idx_digital_engagement_customer_id ON silver.digital_engagement(customer_id);

CREATE INDEX IF NOT EXISTS idx_customers_status_segment ON silver.customers(customer_status, customer_segment);

-- Create Gold schema (aggregations, metrics)
CREATE SCHEMA IF NOT EXISTS gold;