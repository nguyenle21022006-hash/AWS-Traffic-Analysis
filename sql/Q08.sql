-- Heatmap 10 vung don pho bien nhat x 24 gio.
WITH top_zones AS (
    SELECT pulocationid, pu_borough, pu_zone, SUM(trip_count) AS zone_total
    FROM traffic_analytics_db.agg_pickup_zone_hourly
    GROUP BY pulocationid, pu_borough, pu_zone
    ORDER BY zone_total DESC, pulocationid LIMIT 10
), hourly AS (
    SELECT pulocationid, pu_borough, pu_zone, pickup_hour, SUM(trip_count) AS trip_count
    FROM traffic_analytics_db.agg_pickup_zone_hourly
    GROUP BY pulocationid, pu_borough, pu_zone, pickup_hour
)
SELECT z.pulocationid, z.pu_borough, z.pu_zone, z.zone_total, h.pickup_hour,
       COALESCE(a.trip_count, 0) AS trip_count
FROM top_zones z
CROSS JOIN UNNEST(sequence(0, 23)) AS h(pickup_hour)
LEFT JOIN hourly a ON z.pulocationid = a.pulocationid AND z.pu_borough = a.pu_borough
    AND z.pu_zone = a.pu_zone AND h.pickup_hour = a.pickup_hour
ORDER BY z.zone_total DESC, z.pulocationid, h.pickup_hour;
