-- ============================================
-- MySQL Initialization Script
-- ETL Pipeline: Retail Sales (Domain 9)
-- Student: Darshan Hebe (2547119)
-- ============================================

-- Create the three required schemas
CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS staging;
CREATE DATABASE IF NOT EXISTS reporting;

-- Grant permissions to the airflow user
GRANT ALL PRIVILEGES ON raw.* TO 'airflow'@'%';
GRANT ALL PRIVILEGES ON staging.* TO 'airflow'@'%';
GRANT ALL PRIVILEGES ON reporting.* TO 'airflow'@'%';
FLUSH PRIVILEGES;
