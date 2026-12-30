SELECT pickup_hour, COUNT(*) AS trip_count
FROM traffic_analytics_db.curated_trips
GROUP BY pickup_hour
ORDER BY pickup_hour
