-- Trung binh theo tung chuyen, khong lay AVG cua trung binh cac nhom.
SELECT pickup_hour, SUM(trip_count) AS trip_count,
       ROUND(SUM(sum_duration_minutes) / NULLIF(SUM(trip_count), 0), 3) AS avg_duration_minutes
FROM traffic_analytics_db.agg_hourly_stats
GROUP BY pickup_hour
ORDER BY pickup_hour;
