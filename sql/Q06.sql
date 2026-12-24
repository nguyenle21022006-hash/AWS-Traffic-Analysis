-- Top 10 diem tra.
SELECT dolocationid, do_borough, do_zone, SUM(trip_count) AS trip_count
FROM traffic_analytics_db.agg_dropoff_zone_stats
GROUP BY dolocationid, do_borough, do_zone
ORDER BY trip_count DESC, dolocationid
LIMIT 10;
