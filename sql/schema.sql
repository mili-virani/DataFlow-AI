CREATE DATABASE IF NOT EXISTS dataflow_db;
USE dataflow_db;

CREATE TABLE IF NOT EXISTS nyc_taxi_clean (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    pipeline_run_date DATE NOT NULL,
    vendor_id TINYINT,
    pickup_datetime DATETIME NOT NULL,
    dropoff_datetime DATETIME NOT NULL,
    passenger_count TINYINT,
    trip_distance DECIMAL(8,2),
    pickup_location_id SMALLINT,
    dropoff_location_id SMALLINT,
    payment_type TINYINT,
    fare_amount DECIMAL(10,2),
    tip_amount DECIMAL(10,2),
    total_amount DECIMAL(10,2),
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    INDEX idx_pipeline_run_date (pipeline_run_date),
    INDEX idx_pickup_datetime (pickup_datetime),
    INDEX idx_pickup_location (pickup_location_id)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    run_date DATE NOT NULL,
    rows_extracted INT,
    rows_after_cleaning INT,
    rows_rejected INT,
    quality_score DECIMAL(5,2),
    ai_report_s3_key VARCHAR(255),
    pipeline_status ENUM('success', 'partial', 'failed') NOT NULL,
    duration_seconds INT,
    created_at DATETIME DEFAULT CURRENT_TIMESTAMP,

    INDEX idx_run_date (run_date),
    INDEX idx_pipeline_status (pipeline_status)
);