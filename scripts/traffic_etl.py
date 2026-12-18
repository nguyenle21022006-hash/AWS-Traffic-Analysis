import argparse
import time
from pyspark.sql import SparkSession, functions as F, types as T

# ==============================================================================
# 1. Explicit Schema (18 cột CSV gốc của NYC Yellow Taxi 2019–2020)
#    Đọc timestamp dạng StringType trước để đếm chính xác dòng lỗi định dạng.
# ==============================================================================
TRIP_SCHEMA = T.StructType([
    T.StructField("VendorID", T.IntegerType(), True),
    T.StructField("tpep_pickup_datetime", T.StringType(), True),
    T.StructField("tpep_dropoff_datetime", T.StringType(), True),
    T.StructField("passenger_count", T.IntegerType(), True),
    T.StructField("trip_distance", T.DoubleType(), True),
    T.StructField("RatecodeID", T.IntegerType(), True),
    T.StructField("store_and_fwd_flag", T.StringType(), True),
    T.StructField("PULocationID", T.IntegerType(), True),
    T.StructField("DOLocationID", T.IntegerType(), True),
    T.StructField("payment_type", T.IntegerType(), True),
    T.StructField("fare_amount", T.DoubleType(), True),
    T.StructField("extra", T.DoubleType(), True),
    T.StructField("mta_tax", T.DoubleType(), True),
    T.StructField("tip_amount", T.DoubleType(), True),
    T.StructField("tolls_amount", T.DoubleType(), True),
    T.StructField("improvement_surcharge", T.DoubleType(), True),
    T.StructField("total_amount", T.DoubleType(), True),
    T.StructField("congestion_surcharge", T.DoubleType(), True),
])

LOOKUP_SCHEMA = T.StructType([
    T.StructField("LocationID", T.IntegerType(), True),
    T.StructField("Borough", T.StringType(), True),
    T.StructField("Zone", T.StringType(), True),
    T.StructField("service_zone", T.StringType(), True),
])

RAW_COLS = [field.name for field in TRIP_SCHEMA.fields]

# Các ngày chuyển đổi giờ mùa hè (DST) của America/New_York trong kỳ 01/2019–06/2020
DST_TRANSITION_DATES = ["2019-03-10", "2019-11-03", "2020-03-08"]

START_TS = "2019-01-01 00:00:00"
END_TS = "2020-07-01 00:00:00"
MAX_DURATION_MIN = 360.0   # 6 giờ
MAX_DISTANCE_MI = 200.0    # 200 dặm (~322 km)
MAX_SPEED_KMH = 120.0      # 120 km/h
MILE_TO_KM = 1.60934


def parse_args():
    parser = argparse.ArgumentParser(description="Week 2 Spark ETL - NYC Yellow Taxi")
    parser.add_argument("--input", required=True, help="S3 glob path cho raw CSV")
    parser.add_argument("--lookup", required=True, help="S3 path cho taxi_zone_lookup.csv")
    parser.add_argument("--curated", required=True, help="S3 output path cho curated Parquet")
    parser.add_argument("--agg", required=True, help="S3 base output path cho agg Parquet")
    parser.add_argument("--staging", default="hdfs:///tmp/w2_etl_staging", help="HDFS staging tam")
    return parser.parse_args()


def main():
    t0 = time.time()
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName("NYC_Taxi_Week2_Spark_ETL")
        # Giữ UTC để không dịch chuyển giờ địa phương NYC trong chuỗi CSV
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 80)
    print("START WEEK 2 SPARK ETL")
    print(f"Input   : {args.input}")
    print(f"Lookup  : {args.lookup}")
    print(f"Curated : {args.curated}")
    print(f"Agg     : {args.agg}")
    print(f"Staging : {args.staging}")
    print("=" * 80)

    # 1. Đọc CSV gốc và bảng Taxi Zone Lookup với schema tường minh
    df_raw = (
        spark.read
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(TRIP_SCHEMA)
        .csv(args.input)
    )

    df_lookup_raw = (
        spark.read
        .option("header", "true")
        .option("quote", '"')
        .option("escape", '"')
        .schema(LOOKUP_SCHEMA)
        .csv(args.lookup)
    )

    lookup_raw_count = df_lookup_raw.count()
    df_lookup = (
        df_lookup_raw
        .filter(F.col("LocationID").isNotNull())
        .dropDuplicates(["LocationID"])
        .select(
            F.col("LocationID"),
            F.coalesce(F.trim(F.col("Borough")), F.lit("Unknown")).alias("Borough"),
            F.coalesce(F.trim(F.col("Zone")), F.lit("Unknown")).alias("Zone"),
        )
    )
    lookup_clean_count = df_lookup.count()
    print(f"[LOOKUP] Rows before dedup={lookup_raw_count}, after dedup={lookup_clean_count}")

    raw_input_count = df_raw.count()
    print(f"[RAW] Total input rows = {raw_input_count:,}")

    print("[RAW] Sample 5 rows before cleaning:")
    df_raw.select(
        "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "PULocationID", "DOLocationID", "passenger_count",
        "trip_distance", "fare_amount", "total_amount"
    ).show(5, truncate=False)

    # 2. Loại trùng lặp hoàn toàn trên cả 18 cột gốc
    df_dedup = df_raw.dropDuplicates(RAW_COLS)

    # 3. Chuẩn hóa kiểu dữ liệu, tính đặc trưng và gán nhãn lý do loại không đếm chồng
    pickup_ts = F.to_timestamp(F.trim(F.col("tpep_pickup_datetime")), "yyyy-MM-dd HH:mm:ss")
    dropoff_ts = F.to_timestamp(F.trim(F.col("tpep_dropoff_datetime")), "yyyy-MM-dd HH:mm:ss")

    duration_min = (F.unix_timestamp(dropoff_ts) - F.unix_timestamp(pickup_ts)) / F.lit(60.0)
    distance_km = F.col("trip_distance") * F.lit(MILE_TO_KM)
    speed_kmh = F.when(duration_min > 0, distance_km / (duration_min / F.lit(60.0))).otherwise(F.lit(None))

    pu_valid_zone = F.col("PULocationID").between(1, 263)
    do_valid_zone = F.col("DOLocationID").between(1, 263)

    df_feat = df_dedup.select(
        pickup_ts.alias("tpep_pickup_datetime"),
        dropoff_ts.alias("tpep_dropoff_datetime"),
        F.col("PULocationID"),
        F.col("DOLocationID"),
        F.col("trip_distance"),
        F.col("passenger_count"),
        F.col("fare_amount"),
        F.col("total_amount"),
        F.round(duration_min, 3).alias("duration_minutes"),
        F.round(distance_km, 4).alias("distance_km"),
        F.round(speed_kmh, 3).alias("speed_kmh"),
    ).withColumn(
        "dq_reason",
        F.when(F.col("tpep_pickup_datetime").isNull(), F.lit("R2_INVALID_PICKUP_TS"))
         .when(
             (F.col("tpep_pickup_datetime") < F.lit(START_TS).cast("timestamp")) |
             (F.col("tpep_pickup_datetime") >= F.lit(END_TS).cast("timestamp")),
             F.lit("R3_OUT_OF_RANGE_PICKUP")
         )
         .when(
             F.col("tpep_dropoff_datetime").isNull() |
             F.col("duration_minutes").isNull() |
             (F.col("duration_minutes") <= 0) |
             (F.col("duration_minutes") > MAX_DURATION_MIN),
             F.lit("R4_INVALID_DURATION")
         )
         .when(
             F.col("trip_distance").isNull() |
             (F.col("trip_distance") <= 0) |
             (F.col("trip_distance") > MAX_DISTANCE_MI),
             F.lit("R5_INVALID_DISTANCE")
         )
         .when(
             F.col("speed_kmh").isNull() |
             (F.col("speed_kmh") <= 0) |
             (F.col("speed_kmh") > MAX_SPEED_KMH),
             F.lit("R6_INVALID_SPEED")
         )
         .when(
             F.col("PULocationID").isNull() | F.col("DOLocationID").isNull() |
             ~pu_valid_zone | ~do_valid_zone,
             F.lit("R7_INVALID_ZONE_ID")
         )
         .otherwise(F.lit("KEPT"))
    )

    # Ghi staging Parquet lên HDFS 1 lần để tránh chạy lại shuffle dropDuplicates()
    print(f"[STAGING] Writing checked dataset to {args.staging} ...")
    df_feat.write.mode("overwrite").parquet(args.staging)
    df_staged = spark.read.parquet(args.staging)

    # 4. Đối soát chất lượng dữ liệu (không đếm chồng)
    dq_rows = df_staged.groupBy("dq_reason").count().collect()
    dq_map = {r["dq_reason"]: r["count"] for r in dq_rows}

    after_dedup_count = sum(dq_map.values())
    dup_count = raw_input_count - after_dedup_count

    reason_specs = [
        (0, "R0_INPUT_RAW", "Tong so dong CSV dau vao (raw)", raw_input_count),
        (1, "R1_EXACT_DUPLICATE", "Trung lap hoan toan tren 18 cot goc", dup_count),
        (2, "R2_INVALID_PICKUP_TS", "tpep_pickup_datetime null hoac sai dinh dang", dq_map.get("R2_INVALID_PICKUP_TS", 0)),
        (3, "R3_OUT_OF_RANGE_PICKUP", "pickup ngoai khoang [2019-01-01, 2020-07-01)", dq_map.get("R3_OUT_OF_RANGE_PICKUP", 0)),
        (4, "R4_INVALID_DURATION", "dropoff null hoac duration <= 0 / > 360 phut", dq_map.get("R4_INVALID_DURATION", 0)),
        (5, "R5_INVALID_DISTANCE", "trip_distance null / <= 0 / > 200 dam", dq_map.get("R5_INVALID_DISTANCE", 0)),
        (6, "R6_INVALID_SPEED", "speed_kmh null / <= 0 / > 120 km/h", dq_map.get("R6_INVALID_SPEED", 0)),
        (7, "R7_INVALID_ZONE_ID", "PU/DO LocationID null hoac ngoai 1-263 (gom 264/265)", dq_map.get("R7_INVALID_ZONE_ID", 0)),
        (8, "KEPT_CURATED", "So dong hop le giu lai tang curated/", dq_map.get("KEPT", 0)),
    ]

    total_dropped = sum(r[3] for r in reason_specs if 1 <= r[0] <= 7)
    kept_count = dq_map.get("KEPT", 0)
    assert raw_input_count == total_dropped + kept_count, (
        f"RECONCILIATION FAILED: {raw_input_count} != {total_dropped} + {kept_count}"
    )

    print("\n" + "=" * 80)
    print("DATA QUALITY RECONCILIATION (NO DOUBLE COUNTING)")
    print("=" * 80)
    dq_table_data = []
    for order, code, desc, cnt in reason_specs:
        pct = (cnt / raw_input_count * 100.0) if raw_input_count > 0 else 0.0
        print(f"  {code:<25} | {cnt:>12,} | {pct:6.3f}% | {desc}")
        dq_table_data.append((order, code, desc, int(cnt), round(pct, 4)))
    print(f"  CHECK: dropped ({total_dropped:,}) + kept ({kept_count:,}) = {total_dropped + kept_count:,} == raw ({raw_input_count:,}) [OK]")
    print("=" * 80 + "\n")

    dq_schema = T.StructType([
        T.StructField("step_order", T.IntegerType(), False),
        T.StructField("reason_code", T.StringType(), False),
        T.StructField("description", T.StringType(), False),
        T.StructField("row_count", T.LongType(), False),
        T.StructField("pct_of_input", T.DoubleType(), False),
    ])
    df_dq = spark.createDataFrame(dq_table_data, schema=dq_schema)
    agg_base = args.agg.rstrip("/")
    df_dq.coalesce(1).write.mode("overwrite").parquet(f"{agg_base}/dq_summary/")
    df_dq.coalesce(1).write.mode("overwrite").option("header", "true").csv(f"{agg_base}/dq_summary_csv/")

    # 5. Tạo tầng curated (trích đặc trưng + Broadcast LEFT JOIN Taxi Zone Lookup)
    lookup_pu = F.broadcast(
        df_lookup.select(
            F.col("LocationID").alias("pu_loc_id"),
            F.col("Borough").alias("pu_borough"),
            F.col("Zone").alias("pu_zone"),
        )
    )
    lookup_do = F.broadcast(
        df_lookup.select(
            F.col("LocationID").alias("do_loc_id"),
            F.col("Borough").alias("do_borough"),
            F.col("Zone").alias("do_zone"),
        )
    )

    # Spark dayofweek: 1=Sunday, 2=Monday, ..., 7=Saturday
    df_curated = (
        df_staged
        .filter(F.col("dq_reason") == "KEPT")
        .drop("dq_reason")
        .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("year", F.year("tpep_pickup_datetime"))
        .withColumn("month", F.month("tpep_pickup_datetime"))
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))
        .withColumn("day_name", F.date_format("tpep_pickup_datetime", "EEE"))
        .withColumn("is_weekend", F.col("day_of_week").isin(1, 7))
        .withColumn("is_zero_passenger", F.col("passenger_count").isNull() | (F.col("passenger_count") <= 0))
        .withColumn("is_negative_amount", (F.col("fare_amount") < 0) | (F.col("total_amount") < 0))
        .withColumn("is_dst_transition_day", F.col("pickup_date").cast("string").isin(DST_TRANSITION_DATES))
        .join(lookup_pu, F.col("PULocationID") == F.col("pu_loc_id"), "left")
        .drop("pu_loc_id")
        .join(lookup_do, F.col("DOLocationID") == F.col("do_loc_id"), "left")
        .drop("do_loc_id")
        .withColumn("pu_borough", F.coalesce(F.col("pu_borough"), F.lit("Unknown")))
        .withColumn("pu_zone", F.coalesce(F.col("pu_zone"), F.lit("Unknown")))
        .withColumn("do_borough", F.coalesce(F.col("do_borough"), F.lit("Unknown")))
        .withColumn("do_zone", F.coalesce(F.col("do_zone"), F.lit("Unknown")))
    )

    # Phân đều mỗi (year, month) thành 3 file Parquet cân bằng cho m4.large và Athena
    curated_path = args.curated.rstrip("/") + "/"
    print(f"[CURATED] Writing partitioned Parquet to {curated_path} ...")
    (
        df_curated
        .repartition(F.col("year"), F.col("month"), (F.rand(seed=42) * 3).cast("int"))
        .write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(curated_path)
    )

    # 6. Đọc lại curated Parquet để kiểm chứng schema, mẫu và các cờ biên
    df_c = spark.read.parquet(curated_path)
    readback_count = df_c.count()
    assert readback_count == kept_count, f"PARQUET READBACK MISMATCH: {readback_count} != {kept_count}"

    print(f"\n[VERIFY] Curated Parquet readback count = {readback_count:,} (matches KEPT_CURATED)")
    print("[VERIFY] Curated Parquet Schema:")
    df_c.printSchema()

    print("[VERIFY] Sample 5 rows after cleaning & JOIN:")
    df_c.select(
        "tpep_pickup_datetime", "pickup_hour", "day_name",
        "pu_zone", "do_zone", "duration_minutes", "distance_km",
        "speed_kmh", "is_zero_passenger", "is_negative_amount"
    ).show(5, truncate=False)

    flags = df_c.agg(
        F.sum(F.when(F.col("is_zero_passenger"), 1).otherwise(0)).alias("zero_or_null_passenger"),
        F.sum(F.when(F.col("is_negative_amount"), 1).otherwise(0)).alias("negative_fare_or_total"),
        F.sum(F.when(F.col("is_dst_transition_day"), 1).otherwise(0)).alias("dst_transition_day_trips"),
    ).collect()[0]
    print(f"[FLAGS IN KEPT] zero_or_null_passenger   = {flags['zero_or_null_passenger']:,}")
    print(f"[FLAGS IN KEPT] negative_fare_or_total   = {flags['negative_fare_or_total']:,}")
    print(f"[FLAGS IN KEPT] dst_transition_day_trips = {flags['dst_transition_day_trips']:,}")

    q_dur = df_c.approxQuantile("duration_minutes", [0.5, 0.95, 0.99], 0.01)
    q_dist = df_c.approxQuantile("distance_km", [0.5, 0.95, 0.99], 0.01)
    q_spd = df_c.approxQuantile("speed_kmh", [0.5, 0.95, 0.99], 0.01)
    print(f"[QUANTILES p50/p95/p99] duration_min={q_dur} | distance_km={q_dist} | speed_kmh={q_spd}")

    # 7. Tổng hợp 5 bảng Parquet cho 10 câu hỏi Athena Q01–Q10 (Tuần 3)
    print(f"\n[AGG] Writing aggregated tables to {agg_base}/ ...")

    # 7.1 hourly_stats -> Q01, Q02, Q03, Q04, Q09
    df_hourly = (
        df_c.groupBy("year", "month", "pickup_date", "day_of_week", "day_name", "is_weekend", "pickup_hour")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("duration_minutes").alias("sum_duration_minutes"),
            F.sum("distance_km").alias("sum_distance_km"),
            F.sum("total_amount").alias("sum_total_amount"),
            F.sum(F.when(~F.col("is_zero_passenger"), 1).otherwise(0)).alias("valid_passenger_trips"),
            F.sum(F.when(~F.col("is_zero_passenger"), F.col("passenger_count")).otherwise(0)).alias("sum_passengers"),
        )
    )
    df_hourly.coalesce(4).write.mode("overwrite").parquet(f"{agg_base}/hourly_stats/")

    # 7.2 pickup_zone_stats -> Q05
    df_pu = (
        df_c.groupBy("year", "month", "PULocationID", "pu_borough", "pu_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("sum_total_amount"),
            F.sum("distance_km").alias("sum_distance_km"),
        )
    )
    df_pu.coalesce(2).write.mode("overwrite").parquet(f"{agg_base}/pickup_zone_stats/")

    # 7.3 dropoff_zone_stats -> Q06
    df_do = (
        df_c.groupBy("year", "month", "DOLocationID", "do_borough", "do_zone")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("sum_total_amount"),
            F.sum("distance_km").alias("sum_distance_km"),
        )
    )
    df_do.coalesce(2).write.mode("overwrite").parquet(f"{agg_base}/dropoff_zone_stats/")

    # 7.4 pickup_zone_hourly -> Q08 (Heatmap)
    df_pu_hr = (
        df_c.groupBy("year", "month", "PULocationID", "pu_borough", "pu_zone", "pickup_hour")
        .agg(F.count("*").alias("trip_count"))
    )
    df_pu_hr.coalesce(2).write.mode("overwrite").parquet(f"{agg_base}/pickup_zone_hourly/")

    # 7.5 od_hourly_stats -> Q07 (Top OD) & Q10 (OD tốc độ thấp giờ cao điểm)
    df_od_hr = (
        df_c.groupBy(
            "year", "month", "pickup_hour",
            "PULocationID", "pu_borough", "pu_zone",
            "DOLocationID", "do_borough", "do_zone",
        )
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("duration_minutes").alias("sum_duration_minutes"),
            F.sum("distance_km").alias("sum_distance_km"),
            F.sum("speed_kmh").alias("sum_speed_kmh"),
        )
    )
    df_od_hr.repartition(8).write.mode("overwrite").parquet(f"{agg_base}/od_hourly_stats/")

    # 8. Đối soát tổng lượt chuyến của các bảng agg/ với curated/
    sum_hourly = spark.read.parquet(f"{agg_base}/hourly_stats/").agg(F.sum("trip_count")).collect()[0][0]
    sum_pu = spark.read.parquet(f"{agg_base}/pickup_zone_stats/").agg(F.sum("trip_count")).collect()[0][0]
    sum_do = spark.read.parquet(f"{agg_base}/dropoff_zone_stats/").agg(F.sum("trip_count")).collect()[0][0]
    sum_od = spark.read.parquet(f"{agg_base}/od_hourly_stats/").agg(F.sum("trip_count")).collect()[0][0]

    print("\n" + "=" * 80)
    print("CROSS-CHECK AGG TOTALS VS CURATED")
    print(f"  curated/trips/       : {readback_count:,}")
    print(f"  agg/hourly_stats/    : {sum_hourly:,}")
    print(f"  agg/pickup_zone/     : {sum_pu:,}")
    print(f"  agg/dropoff_zone/    : {sum_do:,}")
    print(f"  agg/od_hourly_stats/ : {sum_od:,}")
    assert sum_hourly == readback_count == sum_pu == sum_do == sum_od, "AGG TOTAL MISMATCH!"
    print("  ALL AGG TOTALS MATCH CURATED 100% [OK]")
    print("=" * 80)

    print("[VERIFY] Row count by year-month in curated/trips/:")
    df_c.groupBy("year", "month").count().orderBy("year", "month").show(24, truncate=False)

    elapsed = time.time() - t0
    print(f"\nDONE! Total runtime: {elapsed / 60.0:.2f} minutes ({elapsed:.1f} seconds)")
    spark.stop()


if __name__ == "__main__":
    main()