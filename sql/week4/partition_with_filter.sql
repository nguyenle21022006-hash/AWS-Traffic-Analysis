SELECT pickup_hour, COUNT(*) AS trip_count
FROM traffic_analytics_db.curated_trips
WHERE pickup_date >= DATE '2019-01-01'
  AND pickup_date < DATE '2019-02-01'
  AND year = 2019
  AND month = 1
GROUP BY pickup_hour
ORDER BY pickup_hour;
