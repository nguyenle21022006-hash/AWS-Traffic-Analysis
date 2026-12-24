-- Trung binh so chuyen theo gio tren moi ngay co du lieu, khong dem lap ngay.
WITH days AS (
    SELECT is_weekend, COUNT(DISTINCT pickup_date) AS observed_days
    FROM traffic_analytics_db.agg_hourly_stats GROUP BY is_weekend
), totals AS (
    SELECT is_weekend, pickup_hour, SUM(trip_count) AS trip_count
    FROM traffic_analytics_db.agg_hourly_stats GROUP BY is_weekend, pickup_hour
)
SELECT d.is_weekend, h.pickup_hour, d.observed_days,
       COALESCE(t.trip_count, 0) AS trip_count,
       ROUND(CAST(COALESCE(t.trip_count, 0) AS DOUBLE) / d.observed_days, 2) AS avg_trips_per_day
FROM days d
CROSS JOIN UNNEST(sequence(0, 23)) AS h(pickup_hour)
LEFT JOIN totals t ON d.is_weekend = t.is_weekend AND h.pickup_hour = t.pickup_hour
ORDER BY d.is_weekend, h.pickup_hour;
