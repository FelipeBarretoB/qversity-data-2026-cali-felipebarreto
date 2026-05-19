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

-- Create Silver schema 
CREATE SCHEMA IF NOT EXISTS silver;

-- Create processed_data table
CREATE TABLE IF NOT EXISTS silver.processed_data (
    id SERIAL PRIMARY KEY,
    data JSONB NOT NULL,
    created_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Create index
CREATE INDEX IF NOT EXISTS idx_processed_data_created 
ON silver.processed_data(created_timestamp DESC);

-- Create Gold schema 
CREATE SCHEMA IF NOT EXISTS gold;