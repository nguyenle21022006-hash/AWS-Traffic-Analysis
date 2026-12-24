"""Kiểm thử tích hợp cục bộ. Chạy bằng .venv/Scripts/python.exe scripts/test_traffic_etl.py."""
import argparse
import csv
from datetime import datetime
import math
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import pyspark
from pyspark.sql import SparkSession

if __package__:
    from . import traffic_etl
else:
    import traffic_etl


REASONS = (
    "R1_EXACT_DUPLICATE",
    "R2_INVALID_PICKUP_TS",
    "R3_OUT_OF_RANGE_PICKUP",
    "R4_INVALID_DURATION",
    "R5_INVALID_DISTANCE",
    "R6_INVALID_SPEED",
    "R7_INVALID_ZONE_ID",
)

TABLES = (
    "hourly_stats",
    "pickup_zone_stats",
    "dropoff_zone_stats",
    "pickup_zone_hourly",
    "od_hourly_stats",
)



def write_csv(path, header, rows):

    with path.open(
        "w",
        encoding="utf-8",
        newline=""
    ) as stream:

        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def make_inputs(raw, lookup, extended=False):

    columns = traffic_etl.TRIP_SCHEMA.fieldNames()

    normal = dict(zip(columns, (
        1,
        "2019-05-02 08:10:00",
        "2019-05-02 08:40:00",
        2,
        5.0,
        1,
        "N",
        10,
        20,
        1,
        18.0,
        0,
        0.5,
        2,
        0,
        0.3,
        20.8,
        0,
    ), strict=True))

    negative = dict(
        normal,
        tpep_pickup_datetime="2020-06-15 17:55:00",
        tpep_dropoff_datetime="2020-06-15 18:10:00",
        trip_distance=2.0,
        PULocationID=20,
        DOLocationID=10,
        fare_amount=-8.0,
        tip_amount=0,
        total_amount=-7.2
    )

    rows = [
        normal,
        negative,

        # R1: Duplicate
        normal,

        # R2: Invalid pickup timestamp
        dict(
            normal,
            tpep_pickup_datetime="invalid"
        ),

        # R3: Out of range
        dict(
            normal,
            tpep_pickup_datetime="2020-07-01 08:10:00",
            tpep_dropoff_datetime="2020-07-01 08:40:00"
        ),

        # R4: Invalid duration
        dict(
            normal,
            tpep_dropoff_datetime="2019-05-02 08:10:00"
        ),

        # R5: Invalid distance
        dict(normal, trip_distance=0),

        # R6: Invalid speed
        dict(normal, trip_distance=50),

        # R7: Invalid zone
        dict(normal, DOLocationID=264),
    ]

    def valid(
        row,
        duration,
        distance,
        speed,
        pu,
        do,
        negative_flag=False,
        dst=False
    ):

        return {
            "tpep_pickup_datetime":
                row["tpep_pickup_datetime"],

            "PULocationID": row["PULocationID"],
            "DOLocationID": row["DOLocationID"],

            "fare_amount": row["fare_amount"],
            "total_amount": row["total_amount"],
            "passenger_count": row["passenger_count"],

            "is_negative_amount": negative_flag,

            "is_zero_passenger":
                row["passenger_count"] is None
                or row["passenger_count"] <= 0,

            "is_dst_transition_day": dst,

            "duration_minutes": duration,
            "distance_km": distance,
            "speed_kmh": speed,

            "pu_borough": pu[0],
            "pu_zone": pu[1],

            "do_borough": do[0],
            "do_zone": do[1],
        }

    east = ("Queens", "East Park")
    west = ("Manhattan", "West Square")
    unknown = ("Unknown", "Unknown")

    expected = [
        valid(
            normal,
            30.0,
            8.0467,
            16.093,
            east,
            west
        ),

        valid(
            negative,
            15.0,
            3.2187,
            12.875,
            west,
            east,
            negative_flag=True
        )
    ]

    counts = dict.fromkeys(REASONS, 1)


    if extended:

        extra_invalid = [

            (
                "R2_INVALID_PICKUP_TS",
                dict(
                    normal,
                    tpep_pickup_datetime="bad-second",
                    trip_distance=0
                )
            ),

            (
                "R3_OUT_OF_RANGE_PICKUP",
                dict(
                    normal,
                    tpep_pickup_datetime="2018-12-31 08:10:00",
                    tpep_dropoff_datetime="2018-12-31 08:40:00",
                    trip_distance=0
                )
            ),

            (
                "R4_INVALID_DURATION",
                dict(
                    normal,
                    tpep_dropoff_datetime="",
                    trip_distance=0
                )
            ),

            (
                "R4_INVALID_DURATION",
                dict(
                    normal,
                    tpep_dropoff_datetime="2019-05-02 14:10:01"
                )
            ),

            (
                "R5_INVALID_DISTANCE",
                dict(normal, trip_distance=201)
            ),

            (
                "R7_INVALID_ZONE_ID",
                dict(normal, PULocationID=265)
            ),

            (
                "R7_INVALID_ZONE_ID",
                dict(normal, DOLocationID=None)
            ),
        ]

        for reason, row in extra_invalid:

            rows.append(row)
            counts[reason] += 1

        extra_valid = [

            (
                dict(
                    normal,
                    tpep_pickup_datetime="2019-01-01 00:00:00",
                    tpep_dropoff_datetime="2019-01-01 00:30:00",
                    passenger_count=0
                ),
                east,
                west,
                False
            ),

            (
                dict(
                    normal,
                    tpep_pickup_datetime="2019-03-10 08:10:00",
                    tpep_dropoff_datetime="2019-03-10 08:40:00",
                    PULocationID=30,
                    passenger_count=None
                ),
                unknown,
                west,
                True
            ),

            (
                dict(
                    normal,
                    tpep_pickup_datetime="2019-05-02 08:15:00",
                    tpep_dropoff_datetime="2019-05-02 08:45:00",
                    passenger_count=1
                ),
                east,
                west,
                False
            ),

            (
                dict(
                    normal,
                    tpep_pickup_datetime="2020-06-30 23:59:59",
                    tpep_dropoff_datetime="2020-07-01 00:29:59"
                ),
                east,
                west,
                False
            ),
        ]

        for row, pu, do, dst in extra_valid:

            rows.append(row)

            expected.append(
                valid(
                    row,
                    30.0,
                    8.0467,
                    16.093,
                    pu,
                    do,
                    dst=dst
                )
            )

    # Expected date/time features

    for row in expected:

        dt = datetime.fromisoformat(
            row["tpep_pickup_datetime"]
        )

        row.update(
            year=dt.year,
            month=dt.month,
            pickup_date=dt.date(),
            pickup_hour=dt.hour,

            day_of_week=(dt.weekday() + 1) % 7 + 1,

            day_name=(
                "Mon", "Tue", "Wed", "Thu",
                "Fri", "Sat", "Sun"
            )[dt.weekday()],

            is_weekend=dt.weekday() >= 5
        )

    write_csv(
        raw,
        columns,
        (
            [row[key] for key in columns]
            for row in rows
        )
    )

    write_csv(
        lookup,
        traffic_etl.LOOKUP_SCHEMA.fieldNames(),
        [
            (10, "Queens", "East Park", "Boro Zone"),
            (20, "Manhattan", "West Square", "Yellow Zone"),
        ]
    )

    with raw.open(
        encoding="utf-8",
        newline=""
    ) as stream:

        data = list(csv.reader(stream))

    if (
        data[0] != columns
        or len(data) != len(rows) + 1
        or any(len(r) != 18 for r in data)
    ):

        raise ValueError(
            "CSV: incorrect header, count or column width"
        )

    assert len(rows) == (
        sum(counts.values()) + len(expected)
    )

    return len(rows), counts, expected


def read_dq(folder):

    counts = {}

    for part in folder.glob("part-*.csv"):

        with part.open(
            encoding="utf-8",
            newline=""
        ) as stream:

            for row in csv.DictReader(stream):

                code = row["reason_code"]

                if code in counts:

                    raise ValueError(
                        f"Duplicate reason_code: {code}"
                    )

                counts[code] = int(row["row_count"])

    return counts



AGG_SPECS = {

    "hourly_stats": (
        (
            "year",
            "month",
            "pickup_date",
            "day_of_week",
            "day_name",
            "is_weekend",
            "pickup_hour"
        ),
        (
            "duration_minutes",
            "distance_km",
            "total_amount",
            "valid_passenger_trips",
            "passengers"
        )
    ),

    "pickup_zone_stats": (
        (
            "year",
            "month",
            "PULocationID",
            "pu_borough",
            "pu_zone"
        ),
        (
            "total_amount",
            "distance_km"
        )
    ),

    "dropoff_zone_stats": (
        (
            "year",
            "month",
            "DOLocationID",
            "do_borough",
            "do_zone"
        ),
        (
            "total_amount",
            "distance_km"
        )
    ),

    "pickup_zone_hourly": (
        (
            "year",
            "month",
            "PULocationID",
            "pu_borough",
            "pu_zone",
            "pickup_hour"
        ),
        ()
    ),

    "od_hourly_stats": (
        (
            "year",
            "month",
            "pickup_hour",
            "PULocationID",
            "pu_borough",
            "pu_zone",
            "DOLocationID",
            "do_borough",
            "do_zone"
        ),
        (
            "duration_minutes",
            "distance_km",
            "speed_kmh"
        )
    ),
}


def metric(row, name):

    if name == "valid_passenger_trips":

        return int(not row["is_zero_passenger"])

    if name == "passengers":

        return (
            row["passenger_count"]
            if not row["is_zero_passenger"]
            else 0
        )

    return row[name]



def verify(
    staging,
    curated,
    agg,
    n_raw,
    expected_counts,
    expected_trips
):

    failures = []

    def check(label, actual, expected):

        equal = (
            math.isclose(
                actual,
                expected,
                rel_tol=1e-9,
                abs_tol=1e-8
            )
            if isinstance(expected, float)
            and isinstance(actual, (int, float))
            else actual == expected
        )

        if equal:

            print(f"PASS {label} = {actual}")

        else:

            print(
                f"FAIL {label}: "
                f"expected {expected}, got {actual}"
            )

            failures.append(label)

    counts = read_dq(
        agg / "dq_summary_csv"
    )

    n_kept = len(expected_trips)

    n_dropped = sum(
        expected_counts.values()
    )

    check(
        "R0_INPUT_RAW",
        counts.get("R0_INPUT_RAW"),
        n_raw
    )

    for code in REASONS:

        check(
            code,
            counts.get(code),
            expected_counts[code]
        )

    check(
        "Dropped",
        sum(
            counts.get(code, 0)
            for code in REASONS
        ),
        n_dropped
    )

    check(
        "KEPT_CURATED",
        counts.get("KEPT_CURATED"),
        n_kept
    )

    check(
        "DQ reconciliation",
        counts.get("KEPT_CURATED", 0)
        + sum(
            counts.get(code, 0)
            for code in REASONS
        ),
        n_raw
    )

    check(
        "DQ codes",
        set(counts),
        {
            "R0_INPUT_RAW",
            "KEPT_CURATED",
            *REASONS
        }
    )

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("VerifyTrafficETL")
        .getOrCreate()
    )

    try:

        spark.conf.set(
            "spark.sql.session.timeZone",
            "UTC"
        )

        # Verify DQ summary Parquet

        dq_parquet = spark.read.parquet(
            (agg / "dq_summary").as_uri()
        ).collect()

        check(
            "DQ Parquet codes and counts",
            {
                r.reason_code: r.row_count
                for r in dq_parquet
            },
            counts
        )

        check(
            "DQ Parquet rows",
            len(dq_parquet),
            len(counts)
        )

        for row in dq_parquet:

            if row.reason_code in counts:

                check(
                    f"{row.reason_code} pct",
                    row.pct_of_input,
                    round(
                        counts[row.reason_code] / n_raw * 100,
                        4
                    )
                )

        # Verify staging

        staged = spark.read.parquet(
            staging.as_uri()
        ).select("dq_reason").collect()

        check(
            "Staging Parquet rows",
            len(staged),
            n_raw - expected_counts[REASONS[0]]
        )

        reasons = [
            code
            for code in REASONS[1:]
            for _ in range(expected_counts[code])
        ]

        check(
            "Staging dq_reason",
            sorted(row.dq_reason for row in staged),
            sorted(reasons + ["KEPT"] * n_kept)
        )

        # Verify Curated features

        from pyspark.sql import functions as F

        curated_df = spark.read.parquet(
            curated.as_uri()
        )

        check(
            "Curated column count",
            len(curated_df.columns),
            25
        )

        trips = curated_df.withColumn(
            "tpep_pickup_datetime",
            F.date_format(
                "tpep_pickup_datetime",
                "yyyy-MM-dd HH:mm:ss"
            )
        ).collect()

        by_ts = {
            r.tpep_pickup_datetime: r.asDict()
            for r in trips
        }

        check(
            "Curated rows",
            len(trips),
            n_kept
        )

        check(
            "Curated pickup timestamps",
            set(by_ts),
            {
                r["tpep_pickup_datetime"]
                for r in expected_trips
            }
        )

        for expected in expected_trips:

            ts = expected["tpep_pickup_datetime"]

            actual = by_ts.get(ts, {})

            for field, value in expected.items():

                check(
                    f"{ts} {field}",
                    actual.get(field),
                    value
                )

        # Verify all 5 aggregation tables

        for table, (keys, metrics) in AGG_SPECS.items():

            predicted = {}

            for trip in expected_trips:

                group = tuple(
                    trip[key] for key in keys
                )

                item = predicted.setdefault(
                    group,
                    {
                        "trip_count": 0,
                        **{
                            (
                                "valid_passenger_trips"
                                if name == "valid_passenger_trips"
                                else "sum_" + name
                            ): 0

                            for name in metrics
                        }
                    }
                )

                item["trip_count"] += 1

                for name in metrics:

                    col = (
                        "valid_passenger_trips"
                        if name == "valid_passenger_trips"
                        else "sum_" + name
                    )

                    item[col] += metric(trip, name)

            rows = spark.read.parquet(
                (agg / table).as_uri()
            ).collect()

            actual_groups = {
                tuple(row[k] for k in keys):
                    row.asDict()
                for row in rows
            }

            check(
                f"{table} group count",
                len(rows),
                len(predicted)
            )

            check(
                f"{table} group keys",
                set(actual_groups),
                set(predicted)
            )

            check(
                f"{table} SUM(trip_count)",
                sum(r.trip_count for r in rows),
                n_kept
            )

            for key, values in predicted.items():

                for col, value in values.items():

                    check(
                        f"{table} {key} {col}",
                        actual_groups.get(key, {}).get(col),
                        value
                    )

    finally:

        spark.stop()

    return int(bool(failures))



def windows_local_fs(root):

    classes = root / "classes"

    classes.mkdir()

    source = root / "TaxiLocalFS.scala"

    source.write_text("""
import org.apache.hadoop.fs.{
  FileStatus, LocalFileSystem, Path, RawLocalFileSystem
}
import org.apache.hadoop.fs.permission.FsPermission

class TaxiLocalFS extends LocalFileSystem(new RawLocalFileSystem {

  private val root =
    new java.io.File(sys.env("TAXI_TEST_ROOT"))
    .getCanonicalFile.toPath

  override def setPermission(
    p: Path,
    mode: FsPermission
  ): Unit = {

    if (!pathToFile(p).getCanonicalFile.toPath.startsWith(root))
      super.setPermission(p, mode)
  }

  override def listStatus(p: Path): Array[FileStatus] = {

    val dir = pathToFile(p)

    if (!dir.isDirectory ||
        !dir.getCanonicalFile.toPath.startsWith(root))
      return super.listStatus(p)

    val files = dir.listFiles()

    if (files == null)
      throw new java.io.IOException("Cannot list " + p)

    files.map(f => getFileStatus(new Path(f.toURI)))
  }
})
""", encoding="utf-8")

    jars = Path(pyspark.__file__).parent / "jars" / "*"

    subprocess.run([
        "java",
        "-cp",
        str(jars),
        "scala.tools.nsc.Main",
        "-usejavacp",
        "-d",
        str(classes),
        str(source),
    ], check=True)

    os.environ["TAXI_TEST_ROOT"] = str(root)

    return (
        f'--driver-class-path "{classes.as_posix()}" '
        '--conf spark.hadoop.fs.file.impl=TaxiLocalFS '
    )



def main():

    parser = argparse.ArgumentParser(
        description="TV2 local ETL integration test"
    )

    parser.add_argument(
        "--suite",
        choices=("basic", "extended"),
        default="basic"
    )

    parser.add_argument(
        "--ansi-disabled",
        action="store_true"
    )

    args = parser.parse_args()

    print(
        f"Python={sys.version.split()[0]} "
        f"PySpark={pyspark.__version__} "
        f"Suite={args.suite}",
        flush=True
    )

    print(
        "LOCAL SYNTHETIC TEST ONLY; NOT AN AWS EMR RUN.",
        flush=True
    )

    if args.ansi_disabled:

        print(
            "TEST OVERRIDE: spark.sql.ansi.enabled=false",
            flush=True
        )

    else:

        print(
            "ANSI: runtime default (no override).",
            flush=True
        )

    os.environ["PYSPARK_PYTHON"] = sys.executable

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"

    with TemporaryDirectory(prefix="taxi_") as tmp:

        root = Path(tmp).resolve()

        raw = root / "trips.csv"

        lookup = root / "taxi_zone_lookup.csv"

        curated = root / "curated"

        agg = root / "agg"

        staging = root / "staging"

        staging.mkdir()

        probe = staging / "write-test"

        probe.write_bytes(b"ok")

        if probe.read_bytes() != b"ok":

            raise IOError(
                f"Cannot read back {probe}"
            )

        probe.unlink()

        staging.rmdir()

        print(
            f"PASS staging create/write/read/delete "
            f"{staging.as_uri()}",
            flush=True
        )

        extra = ""

        if os.name == "nt":

            home = os.environ.get("HADOOP_HOME")

            if not home or not (
                Path(home) / "bin" / "winutils.exe"
            ).is_file():

                print(
                    "SKIP winutils.exe (unavailable). "
                    "Using Windows ACLs in test directory."
                )

                extra = windows_local_fs(root)

        ansi_config = (
            "--conf spark.sql.ansi.enabled=false "
            if args.ansi_disabled
            else ""
        )

        os.environ["PYSPARK_SUBMIT_ARGS"] = (
            "--master local[2] "
            "--conf spark.sql.shuffle.partitions=2 "
            "--conf spark.ui.enabled=false "
            "--conf spark.ui.showConsoleProgress=false "
            f"{extra}{ansi_config}pyspark-shell"
        )

        n_raw, counts, expected = make_inputs(
            raw,
            lookup,
            extended=args.suite == "extended"
        )

        print(
            f"PASS CSV ({n_raw} x 18) + taxi zone lookup",
            flush=True
        )

        result = subprocess.run([
            sys.executable,
            "-u",
            str(Path(traffic_etl.__file__).resolve()),

            "--input",
            raw.as_uri(),

            "--lookup",
            lookup.as_uri(),

            "--curated",
            curated.as_uri(),

            "--agg",
            agg.as_uri(),

            "--staging",
            staging.as_uri(),
        ])

        if result.returncode:

            print(
                f"FAIL traffic_etl.py "
                f"(exit {result.returncode})"
            )

            for label in (
                "Staging readback",
                "dq_summary_csv",
                *REASONS,
                "Curated features",
                "JOIN",
                *TABLES
            ):

                print(
                    f"SKIP {label} (ETL failed)"
                )

            return 1

        print(
            "PASS traffic_etl.py",
            flush=True
        )

        status = verify(
            staging,
            curated,
            agg,
            n_raw,
            counts,
            expected
        )

        print(
            "ETL TEST RESULT:",
            "PASS" if status == 0 else "FAIL",
            flush=True
        )

        return status


if __name__ == "__main__":

    try:

        sys.exit(main())

    except Exception as exc:

        print(
            f"FAIL {type(exc).__name__}: {exc}",
            file=sys.stderr
        )

        raise