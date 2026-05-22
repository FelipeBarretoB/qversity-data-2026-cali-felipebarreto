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
    record_id BIGINT,
    raw_json JSONB,
    customer_id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255),
    email VARCHAR(255),
    phone VARCHAR(20),
    country VARCHAR(100),
    risk_profile VARCHAR(50),
    kyc_status VARCHAR(50),
    account_status VARCHAR(50),
    load_timestamp TIMESTAMP
);

-- Accounts: Array of customer accounts (LEVEL 2A - exploded)
CREATE TABLE IF NOT EXISTS silver.accounts (
    record_id BIGINT,
    customer_id VARCHAR(255),
    account_id VARCHAR(255) PRIMARY KEY,
    account_type VARCHAR(50),
    balance NUMERIC(15,2),
    currency VARCHAR(3),
    status VARCHAR(50),
    load_timestamp TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);

-- Transactions: Array of customer transactions (LEVEL 2B - exploded)
CREATE TABLE IF NOT EXISTS silver.transactions (
    record_id BIGINT,
    customer_id VARCHAR(255),
    account_id VARCHAR(255),
    transaction_id VARCHAR(255) PRIMARY KEY,
    amount NUMERIC(15,2),
    transaction_type VARCHAR(50),
    transaction_date VARCHAR(50),
    status VARCHAR(50),
    load_timestamp TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id),
    FOREIGN KEY (account_id) REFERENCES silver.accounts(account_id)
);

-- Loans: Array of customer loans (LEVEL 2C - exploded)
CREATE TABLE IF NOT EXISTS silver.loans (
    record_id BIGINT,
    customer_id VARCHAR(255),
    account_id VARCHAR(255),
    loan_id VARCHAR(255) PRIMARY KEY,
    loan_amount NUMERIC(15,2),
    interest_rate NUMERIC(5,2),
    status VARCHAR(50),
    term_months INTEGER,
    load_timestamp TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id),
    FOREIGN KEY (account_id) REFERENCES silver.accounts(account_id)
);

-- Credit Info: Credit details object (LEVEL 3A - nested object)
CREATE TABLE IF NOT EXISTS silver.credit_info (
    record_id BIGINT,
    customer_id VARCHAR(255) PRIMARY KEY,
    credit_score NUMERIC(5,0),
    credit_bureau VARCHAR(100),
    delinquencies INTEGER,
    load_timestamp TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);

-- Digital Engagement: Digital behavior object (LEVEL 3B - nested object)
CREATE TABLE IF NOT EXISTS silver.digital_engagement (
    record_id BIGINT,
    customer_id VARCHAR(255) PRIMARY KEY,
    app_logins INTEGER,
    last_login VARCHAR(50),
    notifications_enabled BOOLEAN,
    load_timestamp TIMESTAMP,
    FOREIGN KEY (customer_id) REFERENCES silver.customers(customer_id)
);

-- Create indexes for better query performance
CREATE INDEX IF NOT EXISTS idx_accounts_customer_id ON silver.accounts(customer_id);
CREATE INDEX IF NOT EXISTS idx_transactions_customer_id ON silver.transactions(customer_id);
CREATE INDEX IF NOT EXISTS idx_transactions_account_id ON silver.transactions(account_id);
CREATE INDEX IF NOT EXISTS idx_loans_customer_id ON silver.loans(customer_id);
CREATE INDEX IF NOT EXISTS idx_loans_account_id ON silver.loans(account_id);

-- Create Gold schema (aggregations, metrics)
CREATE SCHEMA IF NOT EXISTS gold;