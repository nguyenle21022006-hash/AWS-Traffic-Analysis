-- Xu huong theo 18 thang; khong gan nguyen nhan tuong quan neu chua co bang chung.
SELECT year, month, SUM(trip_count) AS trip_count
FROM traffic_analytics_db.agg_hourly_stats
GROUP BY year, month
ORDER BY year, month;
