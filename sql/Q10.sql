-- Top 3 gio dong nhat theo Q01, gom tat ca ngay co du lieu.
-- Moi cap OD/ gio phai co >=100 chuyen; loai cung zone vi khong do duoc luong OD lien vung.
-- Toc do binh quan theo chuyen; chi la proxy, khong phai un tac duoc xac nhan.
WITH peak_hours AS (
    SELECT pickup_hour, SUM(trip_count) AS hour_total
    FROM traffic_analytics_db.agg_hourly_stats
    GROUP BY pickup_hour ORDER BY hour_total DESC, pickup_hour LIMIT 3
), od AS (
    SELECT o.pickup_hour, o.pulocationid, o.pu_borough, o.pu_zone,
           o.dolocationid, o.do_borough, o.do_zone,
           SUM(o.trip_count) AS trip_count,
           SUM(o.sum_speed_kmh) / NULLIF(SUM(o.trip_count), 0) AS mean_speed_kmh
    FROM traffic_analytics_db.agg_od_hourly_stats o
    JOIN peak_hours p ON o.pickup_hour = p.pickup_hour
    WHERE o.pulocationid <> o.dolocationid
    GROUP BY o.pickup_hour, o.pulocationid, o.pu_borough, o.pu_zone,
             o.dolocationid, o.do_borough, o.do_zone
    HAVING SUM(o.trip_count) >= 100
)
SELECT pickup_hour, pulocationid, pu_borough, pu_zone, dolocationid, do_borough, do_zone,
       trip_count, ROUND(mean_speed_kmh, 3) AS avg_speed_kmh
FROM od
ORDER BY mean_speed_kmh, trip_count DESC, pickup_hour, pulocationid, dolocationid
LIMIT 10;
