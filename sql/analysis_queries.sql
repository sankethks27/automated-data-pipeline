-- Run against data/warehouse/taxi_analytics.duckdb using DuckDB or Python.
-- 1. Reconciliation, one row per source partition.
SELECT source_month, raw_rows, accepted_rows, rejected_rows,
       round(100.0*rejected_rows/raw_rows,2) AS rejection_pct, total_amount_usd
FROM ingestion_partitions ORDER BY source_month;

-- 2. Daily trend and 7-day trailing mean, after ETL filtering.
SELECT service_date, accepted_trips,
       avg(accepted_trips) OVER (ORDER BY service_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS trailing_mean
FROM mart_daily ORDER BY service_date;

-- 3. Top ten pickup zones.
SELECT * FROM mart_pickup_zone ORDER BY accepted_trips DESC LIMIT 10;

-- 4. Hourly and borough demand pattern.
SELECT z.borough, hour(f.pickup_datetime) AS pickup_hour, count(*) AS accepted_trips
FROM fact_trip f JOIN dim_zone z ON f.pickup_location_id=z.location_id
GROUP BY 1,2 ORDER BY 1,2;

-- 5. Repeat loads are recorded without accumulating fact rows.
SELECT * FROM pipeline_load_history ORDER BY loaded_at_utc;

-- 6. Same-month partition validation against warehouse facts.
SELECT p.source_month,p.accepted_rows,count(f.trip_id) AS fact_rows,
       p.total_amount_usd,sum(f.total_amount) AS fact_total
FROM ingestion_partitions p JOIN fact_trip f USING(source_month)
GROUP BY 1,2,4 ORDER BY 1;

-- 7. Payment mix.
SELECT payment_label,accepted_trips,
       round(100.0*accepted_trips/sum(accepted_trips) OVER(),2) AS trip_pct
FROM mart_payment ORDER BY accepted_trips DESC;
