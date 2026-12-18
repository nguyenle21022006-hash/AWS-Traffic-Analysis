"""Kiểm thử tích hợp cục bộ. Chạy bằng .venv/Scripts/python.exe scripts/test_traffic_etl.py."""

import csv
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
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def make_inputs(raw, lookup):
    columns = traffic_etl.TRIP_SCHEMA.fieldNames()
    normal = dict(zip(columns, (
        1, "2019-05-02 08:10:00", "2019-05-02 08:40:00", 2, 5.0,
        1, "N", 10, 20, 1, 18.0, 0, 0.5, 2, 0, 0.3, 20.8, 0,
    ), strict=True))
    negative = dict(normal, tpep_pickup_datetime="2020-06-15 17:55:00",
                    tpep_dropoff_datetime="2020-06-15 18:10:00", trip_distance=2.0,
                    PULocationID=20, DOLocationID=10, fare_amount=-8.0,
                    tip_amount=0, total_amount=-7.2)
    rows = [
        normal, negative, normal,  # R1
        dict(normal, tpep_pickup_datetime="invalid"),  # R2
        dict(normal, tpep_pickup_datetime="2020-07-01 08:10:00",
             tpep_dropoff_datetime="2020-07-01 08:40:00"),  # R3
        dict(normal, tpep_dropoff_datetime="2019-05-02 08:10:00"),  # R4
        dict(normal, trip_distance=0),  # R5
        dict(normal, trip_distance=50),  # R6
        dict(normal, DOLocationID=264),  # R7
    ]
    write_csv(raw, columns, ([row[key] for key in columns] for row in rows))
    write_csv(lookup, traffic_etl.LOOKUP_SCHEMA.fieldNames(), [
        (10, "Queens", "East Park", "Boro Zone"),
        (20, "Manhattan", "West Square", "Yellow Zone"),
    ])
    with raw.open(encoding="utf-8", newline="") as stream:
        data = list(csv.reader(stream))
    if data[0] != columns or len(data) != 10 or any(len(r) != 18 for r in data):
        raise ValueError("CSV: expected header + 9 rows, 18 columns")


def read_dq(folder):
    counts = {}
    for part in folder.glob("part-*.csv"):
        with part.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                code = row["reason_code"]
                if code in counts:
                    raise ValueError(f"Duplicate reason_code: {code}")
                counts[code] = int(row["row_count"])
    return counts


def verify(staging, curated, agg):
    failures = []

    def check(label, actual, expected):
        if actual == expected:
            print(f"PASS {label} = {actual}")
        else:
            print(f"FAIL {label}: expected {expected}, got {actual}")
            failures.append(label)

    counts = read_dq(agg / "dq_summary_csv")
    check("R0_INPUT_RAW", counts.get("R0_INPUT_RAW"), 9)
    for code in REASONS:
        check(code, counts.get(code), 1)
    check("Dropped", sum(counts.get(code, 0) for code in REASONS), 7)
    check("KEPT_CURATED", counts.get("KEPT_CURATED"), 2)

    spark = SparkSession.builder.master("local[2]").appName("VerifyTrafficETL").getOrCreate()
    try:
        staged = spark.read.parquet(staging.as_uri()).select("dq_reason").collect()
        check("Staging Parquet rows", len(staged), 8)
        check("Staging dq_reason", sorted(row.dq_reason for row in staged),
              sorted([*REASONS[1:], "KEPT", "KEPT"]))
        trips = spark.read.parquet(curated.as_uri()).orderBy("PULocationID").collect()
        check("Curated rows", len(trips), 2)
        # Giá trị kỳ vọng cố định theo thứ tự cột, độc lập với phép tính của ETL.
        fields = ("PULocationID", "DOLocationID", "fare_amount", "is_negative_amount",
                  "duration_minutes", "distance_km", "speed_kmh", "pickup_hour",
                  "pu_borough", "pu_zone", "do_borough", "do_zone")
        expected = [
            (10, 20, 18.0, False, 30.0, 8.0467, 16.093, 8,
             "Queens", "East Park", "Manhattan", "West Square"),
            (20, 10, -8.0, True, 15.0, 3.2187, 12.875, 17,
             "Manhattan", "West Square", "Queens", "East Park"),
        ]
        for i, values in enumerate(expected):
            for field, value in zip(fields, values, strict=True):
                actual = trips[i][field] if i < len(trips) else None
                check(f"PU={values[0]} {field}", actual, value)
        for table in TABLES:
            rows = spark.read.parquet((agg / table).as_uri()).select("trip_count").collect()
            check(f"{table} SUM(trip_count)", sum(r.trip_count for r in rows), 2)
    finally:
        spark.stop()
    return int(bool(failures))


def windows_local_fs(root):
    """Dùng ACL kế thừa của Windows cho file tạm, không cần winutils hay hadoop.dll."""
    classes = root / "classes"
    classes.mkdir()
    source = root / "TaxiLocalFS.scala"
    source.write_text("""
import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission

class TaxiLocalFS extends LocalFileSystem(new RawLocalFileSystem {
  private val root = new java.io.File(sys.env("TAXI_TEST_ROOT")).getCanonicalFile.toPath

  override def setPermission(p: Path, mode: FsPermission): Unit = {
    if (!pathToFile(p).getCanonicalFile.toPath.startsWith(root)) super.setPermission(p, mode)
  }

  // Use Java directory listing instead of Hadoop NativeIO.Windows.access0.
  override def listStatus(p: Path): Array[FileStatus] = {
    val dir = pathToFile(p)
    if (!dir.isDirectory || !dir.getCanonicalFile.toPath.startsWith(root)) return super.listStatus(p)
    val files = dir.listFiles()
    if (files == null) throw new java.io.IOException("Cannot list " + p)
    files.map(f => getFileStatus(new Path(f.toURI)))
  }
})
""", encoding="utf-8")
    jars = Path(pyspark.__file__).parent / "jars" / "*"
    subprocess.run([
        "java", "-cp", str(jars), "scala.tools.nsc.Main", "-usejavacp",
        "-d", str(classes), str(source),
    ], check=True)
    os.environ["TAXI_TEST_ROOT"] = str(root)
    return f'--driver-class-path "{classes.as_posix()}" --conf spark.hadoop.fs.file.impl=TaxiLocalFS '


def main():
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    with TemporaryDirectory(prefix="taxi_") as tmp:
        root = Path(tmp).resolve()
        raw, lookup = root / "trips.csv", root / "taxi_zone_lookup.csv"
        curated, agg, staging = root / "curated", root / "agg", root / "staging"
        staging.mkdir()
        probe = staging / "write-test"
        probe.write_bytes(b"ok")
        if probe.read_bytes() != b"ok":
            raise IOError(f"Cannot read back {probe}")
        probe.unlink()
        staging.rmdir()
        print(f"PASS staging create/write/read/delete {staging.as_uri()}", flush=True)
        extra = ""
        if os.name == "nt":
            home = os.environ.get("HADOOP_HOME")
            if not home or not (Path(home) / "bin" / "winutils.exe").is_file():
                print("SKIP winutils.exe (unavailable). Using Windows ACLs in test directory.")
                extra = windows_local_fs(root)
        os.environ["PYSPARK_SUBMIT_ARGS"] = (
            "--master local[2] --conf spark.sql.shuffle.partitions=2 "
            "--conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false "
            f"{extra}pyspark-shell"
        )
        make_inputs(raw, lookup)
        print("PASS CSV (9 x 18) + taxi zone lookup", flush=True)
        result = subprocess.run([
            sys.executable, "-u", str(Path(traffic_etl.__file__).resolve()),
            "--input", raw.as_uri(), "--lookup", lookup.as_uri(),
            "--curated", curated.as_uri(), "--agg", agg.as_uri(),
            "--staging", staging.as_uri(),
        ])
        if result.returncode:
            print(f"FAIL traffic_etl.py (exit {result.returncode})")
            for label in ("Staging readback", "dq_summary_csv", *REASONS,
                          "Curated features", "JOIN", *TABLES):
                print(f"SKIP {label} (ETL failed)")
            return 1
        print("PASS traffic_etl.py", flush=True)
        return verify(staging, curated, agg)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"FAIL {type(exc).__name__}: {exc}", file=sys.stderr)
        raise
