SELECT
    year,
    month,
    COUNT(*) AS total_trips,
    MIN(pickup_date) AS first_date,
    MAX(pickup_date) AS last_date
FROM traffic_analytics_db.curated_trips
GROUP BY year, month
ORDER BY year, month
