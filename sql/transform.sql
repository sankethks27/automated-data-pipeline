-- Deduplicate exact records using all original source fields (not just timestamps).
CREATE TEMP TABLE typed AS
SELECT
  file_row_number + 1 AS source_row,
  ROW_NUMBER() OVER (PARTITION BY VendorID, lpep_pickup_datetime, lpep_dropoff_datetime,
    store_and_fwd_flag, RatecodeID, PULocationID, DOLocationID, passenger_count,
    trip_distance, fare_amount, extra, mta_tax, tip_amount, tolls_amount,
    ehail_fee, improvement_surcharge, total_amount, payment_type, trip_type,
    congestion_surcharge ORDER BY file_row_number) AS duplicate_ordinal,
  TRY_CAST(VendorID AS INTEGER) AS vendor_id,
  TRY_CAST(lpep_pickup_datetime AS TIMESTAMP) AS pickup_datetime,
  TRY_CAST(lpep_dropoff_datetime AS TIMESTAMP) AS dropoff_datetime,
  CAST(store_and_fwd_flag AS VARCHAR) AS store_and_fwd_flag,
  TRY_CAST(RatecodeID AS INTEGER) AS rate_code_id,
  TRY_CAST(PULocationID AS INTEGER) AS pickup_location_id,
  TRY_CAST(DOLocationID AS INTEGER) AS dropoff_location_id,
  TRY_CAST(passenger_count AS INTEGER) AS passenger_count,
  TRY_CAST(trip_distance AS DOUBLE) AS trip_distance,
  TRY_CAST(fare_amount AS DECIMAL(14,2)) AS fare_amount,
  TRY_CAST(extra AS DECIMAL(14,2)) AS extra,
  TRY_CAST(mta_tax AS DECIMAL(14,2)) AS mta_tax,
  TRY_CAST(tip_amount AS DECIMAL(14,2)) AS tip_amount,
  TRY_CAST(tolls_amount AS DECIMAL(14,2)) AS tolls_amount,
  TRY_CAST(ehail_fee AS DECIMAL(14,2)) AS ehail_fee,
  TRY_CAST(improvement_surcharge AS DECIMAL(14,2)) AS improvement_surcharge,
  TRY_CAST(total_amount AS DECIMAL(14,2)) AS total_amount,
  TRY_CAST(payment_type AS INTEGER) AS payment_type,
  TRY_CAST(trip_type AS INTEGER) AS trip_type,
  TRY_CAST(congestion_surcharge AS DECIMAL(14,2)) AS congestion_surcharge
FROM input_raw;
-- Mutually exclusive reasons, in declared order of precedence.
CREATE TEMP TABLE classified AS
SELECT t.*, epoch(dropoff_datetime - pickup_datetime)/60.0 AS duration_minutes,
  CASE
    WHEN pickup_datetime IS NULL OR dropoff_datetime IS NULL THEN 'missing_or_invalid_timestamp'
    WHEN pickup_datetime < DATE '__START__' OR pickup_datetime >= DATE '__END__' THEN 'pickup_outside_source_month'
    WHEN dropoff_datetime <= pickup_datetime OR epoch(dropoff_datetime - pickup_datetime)/60.0 > __MAX_DURATION__ THEN 'invalid_duration'
    WHEN trip_distance IS NULL OR NOT isfinite(trip_distance) OR trip_distance <= 0 OR trip_distance > __MAX_MILES__ THEN 'invalid_distance'
    WHEN fare_amount IS NULL OR total_amount IS NULL OR fare_amount < 0 OR total_amount < 0 THEN 'invalid_fare_or_total'
    WHEN pu.location_id IS NULL OR dz.location_id IS NULL THEN 'invalid_zone'
    WHEN duplicate_ordinal > 1 THEN 'exact_duplicate'
    ELSE NULL
  END AS rejection_reason
FROM typed t
LEFT JOIN zone_lookup pu ON t.pickup_location_id=pu.location_id
LEFT JOIN zone_lookup dz ON t.dropoff_location_id=dz.location_id;
