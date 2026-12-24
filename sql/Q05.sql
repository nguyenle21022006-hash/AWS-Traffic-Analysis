-- Top 10 diem don theo ID; ten vung da duoc Spark JOIN.
SELECT pulocationid, pu_borough, pu_zone, SUM(trip_count) AS trip_count
FROM traffic_analytics_db.agg_pickup_zone_stats
GROUP BY pulocationid, pu_borough, pu_zone
ORDER BY trip_count DESC, pulocationid
LIMIT 10;
