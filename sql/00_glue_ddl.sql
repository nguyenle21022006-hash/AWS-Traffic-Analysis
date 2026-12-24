-- =============================================================================
-- OPEN TRAFFIC DATA ANALYSIS WITH SPARK ON EMR AND ATHENA
-- Week 3 - TV1 Deliverable: AWS Glue Data Catalog DDL & Athena Verification
-- Account: 3734-5316-4036 | Region: us-east-1 | Bucket: open-traffic-nyc-taxi-2026
-- IMPORTANT: In Amazon Athena Query Editor, highlight and run ONE statement at a time.
-- =============================================================================

-- -----------------------------------------------------------------------------
-- [1] CREATE GLUE DATABASE
-- -----------------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS traffic_analytics_db
COMMENT 'Open Traffic Data Analysis - NYC Yellow Taxi (2019-01 to 2020-06)'
LOCATION 's3://open-traffic-nyc-taxi-2026/';

-- -----------------------------------------------------------------------------
-- [2] EXTERNAL TABLE: curated_trips (Partitioned by year, month)
--     Note: Verify column names/count against Week 2 Spark printSchema() log
--     in s3://open-traffic-nyc-taxi-2026/logs/j-030773234EWTY0RNWMZC/ before running.
--     (traffic_etl.py outputs 23 data columns + 2 partition columns = 25 total)
-- -----------------------------------------------------------------------------
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.curated_trips (
    tpep_pickup_datetime  timestamp,
    tpep_dropoff_datetime timestamp,
    pulocationid          int,
    dolocationid          int,
    trip_distance         double,
    passenger_count       int,
    fare_amount           double,
    total_amount          double,
    duration_minutes      double,
    distance_km           double,
    speed_kmh             double,
    pickup_date           date,
    pickup_hour           int,
    day_of_week           int,
    day_name              string,
    is_weekend            boolean,
    is_zero_passenger     boolean,
    is_negative_amount    boolean,
    is_dst_transition_day boolean,
    pu_borough            string,
    pu_zone               string,
    do_borough            string,
    do_zone               string
)
PARTITIONED BY (
    year  int,
    month int
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/curated/trips/'
TBLPROPERTIES (
    'classification' = 'parquet',
    'parquet.compression' = 'SNAPPY'
);

-- Register all 18 (year, month) partitions into AWS Glue Data Catalog
MSCK REPAIR TABLE traffic_analytics_db.curated_trips;

-- Inspect registered partitions (expect 18 partitions: 2019/1..12 and 2020/1..6)
SHOW PARTITIONS traffic_analytics_db.curated_trips;

-- -----------------------------------------------------------------------------
-- [3] EXTERNAL TABLES: agg/ (6 pre-aggregated Parquet tables for Q01-Q10)
-- -----------------------------------------------------------------------------

-- 3.1 agg_hourly_stats (Q01, Q02, Q03, Q04, Q09)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_hourly_stats (
    year                  int,
    month                 int,
    pickup_date           date,
    day_of_week           int,
    day_name              string,
    is_weekend            boolean,
    pickup_hour           int,
    trip_count            bigint,
    sum_duration_minutes  double,
    sum_distance_km       double,
    sum_total_amount      double,
    valid_passenger_trips bigint,
    sum_passengers        bigint
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/hourly_stats/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- 3.2 agg_pickup_zone_stats (Q05)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_pickup_zone_stats (
    year             int,
    month            int,
    pulocationid     int,
    pu_borough       string,
    pu_zone          string,
    trip_count       bigint,
    sum_total_amount double,
    sum_distance_km  double
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/pickup_zone_stats/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- 3.3 agg_dropoff_zone_stats (Q06)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_dropoff_zone_stats (
    year             int,
    month            int,
    dolocationid     int,
    do_borough       string,
    do_zone          string,
    trip_count       bigint,
    sum_total_amount double,
    sum_distance_km  double
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/dropoff_zone_stats/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- 3.4 agg_pickup_zone_hourly (Q08 Heatmap)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_pickup_zone_hourly (
    year         int,
    month        int,
    pulocationid int,
    pu_borough   string,
    pu_zone      string,
    pickup_hour  int,
    trip_count   bigint
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/pickup_zone_hourly/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- 3.5 agg_od_hourly_stats (Q07 Top OD & Q10 Peak-hour OD speed)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_od_hourly_stats (
    year                 int,
    month                int,
    pickup_hour          int,
    pulocationid         int,
    pu_borough           string,
    pu_zone              string,
    dolocationid         int,
    do_borough           string,
    do_zone              string,
    trip_count           bigint,
    sum_duration_minutes double,
    sum_distance_km      double,
    sum_speed_kmh        double
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/od_hourly_stats/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- 3.6 agg_dq_summary (Week 2 Data Quality reconciliation table)
CREATE EXTERNAL TABLE IF NOT EXISTS traffic_analytics_db.agg_dq_summary (
    step_order   int,
    reason_code  string,
    description  string,
    row_count    bigint,
    pct_of_input double
)
STORED AS PARQUET
LOCATION 's3://open-traffic-nyc-taxi-2026/agg/dq_summary/'
TBLPROPERTIES ('classification' = 'parquet', 'parquet.compression' = 'SNAPPY');

-- -----------------------------------------------------------------------------
-- [4] ATHENA SMOKE TESTS & CROSS-CHECK VS WEEK 2 SPARK ETL (Target: 98,834,208)
--     Save Query ID, Data scanned, and Run time for EVERY query screenshot!
-- -----------------------------------------------------------------------------

-- Test 1: Sample 5 rows from curated_trips (filter 1 partition to minimize scan)
SELECT *
FROM traffic_analytics_db.curated_trips
WHERE year = 2019 AND month = 1
LIMIT 5;

-- Test 2: Full row count on curated_trips (expect 98,834,208)
SELECT COUNT(*) AS curated_trip_count
FROM traffic_analytics_db.curated_trips;

-- Test 3: Cross-check all aggregated tables vs curated_trips (all expect 98,834,208)
SELECT 'curated_trips' AS table_name, COUNT(*) AS total_trips FROM traffic_analytics_db.curated_trips
UNION ALL
SELECT 'agg_hourly_stats', SUM(trip_count) FROM traffic_analytics_db.agg_hourly_stats
UNION ALL
SELECT 'agg_pickup_zone_stats', SUM(trip_count) FROM traffic_analytics_db.agg_pickup_zone_stats
UNION ALL
SELECT 'agg_dropoff_zone_stats', SUM(trip_count) FROM traffic_analytics_db.agg_dropoff_zone_stats
UNION ALL
SELECT 'agg_pickup_zone_hourly', SUM(trip_count) FROM traffic_analytics_db.agg_pickup_zone_hourly
UNION ALL
SELECT 'agg_od_hourly_stats', SUM(trip_count) FROM traffic_analytics_db.agg_od_hourly_stats;

-- Test 4: Inspect DQ reconciliation summary
SELECT *
FROM traffic_analytics_db.agg_dq_summary
ORDER BY step_order;

-- Test 5: Row count per (year, month) partition
SELECT year, month, COUNT(*) AS trip_count
FROM traffic_analytics_db.curated_trips
GROUP BY year, month
ORDER BY year, month;
