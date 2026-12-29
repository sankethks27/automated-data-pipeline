CREATE TABLE IF NOT EXISTS dim_zone (
  location_id INTEGER PRIMARY KEY, borough VARCHAR, "zone" VARCHAR, service_zone VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_payment (
  payment_type INTEGER PRIMARY KEY, payment_label VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_date (
  service_date DATE PRIMARY KEY, year INTEGER, month INTEGER, day INTEGER, weekday VARCHAR
);
CREATE TABLE IF NOT EXISTS fact_trip (
  trip_id VARCHAR PRIMARY KEY,source_month VARCHAR NOT NULL,source_sha256 VARCHAR NOT NULL,
  source_row BIGINT NOT NULL,vendor_id INTEGER,pickup_datetime TIMESTAMP NOT NULL,
  dropoff_datetime TIMESTAMP NOT NULL,store_and_fwd_flag VARCHAR,rate_code_id INTEGER,
  pickup_location_id INTEGER NOT NULL,dropoff_location_id INTEGER NOT NULL,passenger_count INTEGER,
  trip_distance DOUBLE NOT NULL CHECK (trip_distance > 0),
  fare_amount DECIMAL(14,2) NOT NULL CHECK(fare_amount >= 0),
  extra DECIMAL(14,2),mta_tax DECIMAL(14,2),tip_amount DECIMAL(14,2),tolls_amount DECIMAL(14,2),
  ehail_fee DECIMAL(14,2),improvement_surcharge DECIMAL(14,2),
  total_amount DECIMAL(14,2) NOT NULL CHECK(total_amount >= 0),
  payment_type INTEGER,trip_type INTEGER,congestion_surcharge DECIMAL(14,2),
  duration_minutes DOUBLE NOT NULL CHECK(duration_minutes > 0)
);
CREATE TABLE IF NOT EXISTS ingestion_partitions (
  source_month VARCHAR PRIMARY KEY,source_sha256 VARCHAR NOT NULL,
  raw_rows BIGINT NOT NULL,accepted_rows BIGINT NOT NULL,rejected_rows BIGINT NOT NULL,
  clean_sha256 VARCHAR NOT NULL,quarantine_sha256 VARCHAR NOT NULL,
  total_amount_usd DECIMAL(18,2) NOT NULL,loaded_at_utc TIMESTAMP NOT NULL,run_id VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_load_history (
  run_id VARCHAR NOT NULL,source_month VARCHAR NOT NULL,source_sha256 VARCHAR NOT NULL,
  previous_rows BIGINT,inserted_rows BIGINT,rejected_rows BIGINT,loaded_at_utc TIMESTAMP NOT NULL
);
