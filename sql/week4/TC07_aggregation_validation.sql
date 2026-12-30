SELECT 'curated_trips' AS table_name,
       COUNT(*) AS total_trips
FROM traffic_analytics_db.curated_trips

UNION ALL

SELECT 'agg_hourly_stats', SUM(trip_count)
FROM traffic_analytics_db.agg_hourly_stats

UNION ALL

SELECT 'agg_pickup_zone_stats', SUM(trip_count)
FROM traffic_analytics_db.agg_pickup_zone_stats

UNION ALL

SELECT 'agg_dropoff_zone_stats', SUM(trip_count)
FROM traffic_analytics_db.agg_dropoff_zone_stats

UNION ALL

SELECT 'agg_pickup_zone_hourly', SUM(trip_count)
FROM traffic_analytics_db.agg_pickup_zone_hourly

UNION ALL

SELECT 'agg_od_hourly_stats', SUM(trip_count)
FROM traffic_analytics_db.agg_od_hourly_stats

ORDER BY table_name
