-- Luot chuyen theo gio don, gio dia phuong NYC.
SELECT pickup_hour, SUM(trip_count) AS trip_count
FROM traffic_analytics_db.agg_hourly_stats
GROUP BY pickup_hour
ORDER BY pickup_hour;
