CREATE OR REPLACE VIEW mart_monthly AS
SELECT source_month,count(*) accepted_trips,sum(total_amount) recorded_total_usd,
  round(avg(total_amount),2) avg_total_usd,round(avg(trip_distance),3) avg_distance_miles,round(avg(duration_minutes),2) avg_duration_minutes
FROM fact_trip GROUP BY source_month;
CREATE OR REPLACE VIEW mart_daily AS
SELECT CAST(pickup_datetime AS DATE) service_date,count(*) accepted_trips,sum(total_amount) recorded_total_usd,
  round(avg(trip_distance),3) avg_distance_miles,round(avg(duration_minutes),2) avg_duration_minutes
FROM fact_trip GROUP BY service_date;
CREATE OR REPLACE VIEW mart_pickup_borough AS
SELECT z.borough,count(*) accepted_trips,sum(f.total_amount) recorded_total_usd,round(avg(f.total_amount),2) avg_total_usd
FROM fact_trip f JOIN dim_zone z ON f.pickup_location_id=z.location_id GROUP BY z.borough;
CREATE OR REPLACE VIEW mart_pickup_zone AS
SELECT z.location_id,z.borough,z."zone",count(*) accepted_trips,sum(f.total_amount) recorded_total_usd
FROM fact_trip f JOIN dim_zone z ON f.pickup_location_id=z.location_id GROUP BY ALL;
CREATE OR REPLACE VIEW mart_payment AS
SELECT coalesce(p.payment_label,'Missing / other') payment_label,count(*) accepted_trips,sum(f.total_amount) recorded_total_usd
FROM fact_trip f LEFT JOIN dim_payment p ON p.payment_type=f.payment_type GROUP BY 1;
CREATE OR REPLACE VIEW mart_hourly AS
SELECT hour(pickup_datetime) pickup_hour,count(*) accepted_trips,round(avg(trip_distance),3) avg_distance_miles
FROM fact_trip GROUP BY 1;
CREATE OR REPLACE VIEW mart_routes AS
SELECT pu.borough pickup_borough,dz.borough dropoff_borough,count(*) accepted_trips,sum(f.total_amount) recorded_total_usd,round(avg(f.trip_distance),3) avg_distance_miles
FROM fact_trip f JOIN dim_zone pu ON f.pickup_location_id=pu.location_id JOIN dim_zone dz ON f.dropoff_location_id=dz.location_id GROUP BY 1,2;
