-- OD co huong (A->B khac B->A), khong phai tuyen pho GPS.
SELECT pulocationid, pu_borough, pu_zone, dolocationid, do_borough, do_zone,
       SUM(trip_count) AS trip_count
FROM traffic_analytics_db.agg_od_hourly_stats
GROUP BY pulocationid, pu_borough, pu_zone, dolocationid, do_borough, do_zone
ORDER BY trip_count DESC, pulocationid, dolocationid
LIMIT 10;
