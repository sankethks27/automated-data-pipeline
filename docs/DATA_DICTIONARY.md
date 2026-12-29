# Data dictionary and lineage

The official source PDF in data/reference is the authoritative field-level description.
The project derives an analytical fact table from Green Taxi monthly Parquet inputs.

| Raw field | Warehouse field | Meaning |
|---|---|---|
| VendorID | vendor_id | Provider code |
| lpep_pickup_datetime | pickup_datetime | Source local pickup wall-clock timestamp |
| lpep_dropoff_datetime | dropoff_datetime | Source local dropoff wall-clock timestamp |
| store_and_fwd_flag | store_and_fwd_flag | Store/forward indicator |
| RatecodeID | rate_code_id | Rate code |
| PULocationID | pickup_location_id | Pickup taxi zone ID |
| DOLocationID | dropoff_location_id | Dropoff taxi zone ID |
| passenger_count | passenger_count | Reported passenger count; may be null |
| trip_distance | trip_distance | Reported miles |
| fare_amount | fare_amount | Reported fare, USD |
| extra | extra | Extra charges, USD |
| mta_tax | mta_tax | Reported MTA tax, USD |
| tip_amount | tip_amount | Recorded tip; cash tips are not included |
| tolls_amount | tolls_amount | Reported tolls, USD |
| ehail_fee | ehail_fee | Reported e-hail fee, USD |
| improvement_surcharge | improvement_surcharge | Reported surcharge, USD |
| total_amount | total_amount | Source recorded passenger total, USD |
| payment_type | payment_type | Reported payment code |
| trip_type | trip_type | Trip type code |
| congestion_surcharge | congestion_surcharge | Reported surcharge, USD |

## Derived fields
- trip_id: SHA256 of source file SHA256 + colon + 1-based row number. Deterministic identity for that exact source, not global taxi trip identifier.
- source_month: requested monthly partition.
- source_sha256: digest linking row back to raw source file.
- source_row: 1-based physical ordinal read with DuckDB file_row_number.
- duration_minutes: wall-clock difference in minutes; DST caveat.
- rejection_reason: exclusive first-matched rule; retained alongside the original source fields in rejected Parquet.

## Warehouse tables and logical relationships
- fact_trip: one row per accepted source record, unique trip_id; DECIMAL(14,2) for individual USD values.
- dim_zone: 265 official lookup rows, location_id key, borough, zone, service_zone. Joins to pickup and dropoff separately.
- dim_date: service_date key, year/month/day/weekday; 91 dates for Q1 2024.
- dim_payment: six coded labels; LEFT join to retain null/other.
- ingestion_partitions: one current successful state per month; source and stage checksums, raw/accepted/rejected row counts, exact accepted total, timestamp and run ID.
- pipeline_load_history: one record per successful load including prior and replacement row count; replay adds audit history but not duplicate fact records.
- mart_monthly, daily, pickup_borough, pickup_zone, payment, hourly, routes: grouped analytics; denominators are accepted rows only. Every trip-count mart covers the accepted warehouse; sums of daily/borough/etc. may be validated by tests.

## Quality control
Ten applied checks per month: raw count = clean + quarantine; stage counts match manifest; accepted records non-empty; unique accepted trip IDs/source rows; unique rejected source row; exact total source-row coverage; accepted core data rules hold; reasons reconcile; rejection rate <= configured limit; Decimal total matches. Source and stage SHA verification is additionally enforced before the quality checks; missing or altered artifacts fail fast.

A complete record may be bytewise identical to another (not necessarily a real duplicate); the teaching policy keeps the first exact source record. Sensitive personal identifiers are not required for analysis. Source data has limitations; the pipeline preserves provenance and does not infer individual passenger identities.
