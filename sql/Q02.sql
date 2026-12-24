-- So chuyen theo thu; Spark day_of_week: 1=CN, 2=Thu 2, ..., 7=Thu 7.
-- So sanh trung binh tren so ngay co du lieu cua tung thu.
SELECT day_of_week, day_name,
       COUNT(DISTINCT pickup_date) AS observed_days,
       SUM(trip_count) AS trip_count,
       ROUND(CAST(SUM(trip_count) AS DOUBLE) / COUNT(DISTINCT pickup_date), 2) AS avg_trips_per_day
FROM traffic_analytics_db.agg_hourly_stats
GROUP BY day_of_week, day_name
ORDER BY CASE WHEN day_of_week = 1 THEN 8 ELSE day_of_week END;
