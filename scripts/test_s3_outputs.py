import argparse
import csv
import io
import json
from pathlib import Path
import re
import subprocess
import sys
from datetime import datetime, timezone



REPORT = {
    "R0_INPUT_RAW": 101246797,
    "R1_EXACT_DUPLICATE": 13000,
    "R2_INVALID_PICKUP_TS": 0,
    "R3_OUT_OF_RANGE_PICKUP": 1135,
    "R4_INVALID_DURATION": 341246,
    "R5_INVALID_DISTANCE": 860673,
    "R6_INVALID_SPEED": 90973,
    "R7_INVALID_ZONE_ID": 1105562,
    "KEPT_CURATED": 98834208,
}

PARQUET_PREFIXES = (
    "curated/trips/",
    "agg/hourly_stats/",
    "agg/pickup_zone_stats/",
    "agg/dropoff_zone_stats/",
    "agg/pickup_zone_hourly/",
    "agg/od_hourly_stats/",
    "agg/dq_summary/",
)


def main():

    parser = argparse.ArgumentParser(
        description="Week 2 S3 Read-only Validation"
    )

    parser.add_argument(
        "--bucket",
        default="open-traffic-nyc-taxi-2026"
    )

    parser.add_argument(
        "--region",
        choices=("us-east-1", "us-west-2"),
        default="us-east-1"
    )

    parser.add_argument(
        "--profile"
    )

    parser.add_argument(
        "--expected-account",
        required=True
    )

    parser.add_argument(
        "--manifest",
        type=Path,
        default=(
            Path(__file__).resolve().parents[1]
            / "manifest.csv"
        )
    )

    parser.add_argument(
        "--compare-report",
        action="store_true"
    )

    args = parser.parse_args()

    if not re.fullmatch(
        r"\d{12}",
        args.expected_account
    ):

        parser.error(
            "--expected-account requires 12 digits"
        )

    errors = []


    def check(label, ok, details=""):

        print(
            f"{'PASS' if ok else 'FAIL'} "
            f"{label}: {details}",
            flush=True
        )

        if not ok:

            errors.append(label)

    def aws(*command, raw=False):

        cmd = [
            "aws",
            *command,
            "--region",
            args.region,
            "--no-cli-pager"
        ]

        if args.profile:

            cmd += [
                "--profile",
                args.profile
            ]

        if not raw:

            cmd += [
                "--output",
                "json"
            ]

        result = subprocess.run(
            cmd,
            capture_output=True,
            check=True
        )

        if raw:

            return result.stdout.decode("utf-8")

        return json.loads(result.stdout)

    def list_objects(prefix):

        return aws(
            "s3api",
            "list-objects-v2",
            "--bucket",
            args.bucket,
            "--prefix",
            prefix
        ).get("Contents", [])

    print(
        "WEEK 2 S3 READ-ONLY VALIDATION",
        datetime.now(timezone.utc).isoformat()
    )

    identity = aws(
        "sts",
        "get-caller-identity"
    )

    print(
        f"Account: {identity['Account']} | "
        f"Region: {args.region} | "
        f"Bucket: {args.bucket}"
    )

    if identity["Account"] != args.expected_account:

        print(
            "FAIL wrong account; "
            "stop before accessing project data."
        )

        return 1

    with args.manifest.open(
        encoding="utf-8-sig",
        newline=""
    ) as f:

        manifest = list(csv.DictReader(f))

    for prefix in ("raw/", "lookup/"):

        expected = {
            r["s3_key"]: int(r["size_bytes"])

            for r in manifest

            if r["s3_key"].startswith(prefix)
        }

        actual = {
            o["Key"]: o["Size"]

            for o in list_objects(prefix)

            if o["Key"].lower().endswith(".csv")
        }

        check(
            prefix + " CSV inventory",
            actual == expected,
            f"{len(actual)} files; "
            f"{sum(actual.values()):,} bytes"
        )

        for key, expected_size in expected.items():

            if actual.get(key) != expected_size:

                print(
                    f"Mismatch: {key} | "
                    f"Expected: {expected_size} | "
                    f"Actual: {actual.get(key)}"
                )

        if prefix == "raw/":

            check(
                "Minimum raw dataset 5 GB",
                sum(actual.values()) >= 5_000_000_000
            )

    print(
        "\nOUTPUT OBJECT INVENTORY "
        "(Parquet files only)"
    )

    curated_partitions = set()

    for prefix in PARQUET_PREFIXES:

        files = [
            o for o in list_objects(prefix)

            if o["Key"].endswith(".parquet")
            and o["Size"] > 0
        ]

        size = sum(
            o["Size"]
            for o in files
        )

        check(
            prefix,
            bool(files),
            f"{len(files)} Parquet files | "
            f"{size:,} bytes | "
            f"{size / 1e6:.3f} MB"
        )

        if prefix == "curated/trips/":

            for obj in files:

                match = re.search(
                    r"/year=(\d{4})/month=(\d{1,2})/",
                    obj["Key"]
                )

                if match:

                    curated_partitions.add(
                        tuple(map(int, match.groups()))
                    )

    expected_months = {

        (year, month)

        for year, limit in (
            (2019, 12),
            (2020, 6)
        )

        for month in range(1, limit + 1)
    }

    check(
        "Curated year/month partitions",
        curated_partitions == expected_months,
        f"Actual: {sorted(curated_partitions)}"
    )

    dq_files = [

        obj

        for obj in list_objects(
            "agg/dq_summary_csv/"
        )

        if obj["Key"].endswith(".csv")
        and obj["Size"] > 0
    ]

    check(
        "DQ CSV",
        bool(dq_files),
        f"{len(dq_files)} files; "
        f"{sum(obj['Size'] for obj in dq_files):,} bytes"
    )

    if not dq_files:

        return 1

    counts = {}

    for obj in dq_files:

        if obj["Size"] > 1024 * 1024:

            raise ValueError(
                "DQ summary unexpectedly larger than 1 MiB"
            )

        content = aws(
            "s3",
            "cp",
            f"s3://{args.bucket}/{obj['Key']}",
            "-",
            "--only-show-errors",
            raw=True
        )

        for row in csv.DictReader(
            io.StringIO(content)
        ):

            code = row["reason_code"]

            if code in counts:

                raise ValueError(
                    f"Duplicate DQ reason: {code}"
                )

            counts[code] = int(
                row["row_count"]
            )


    codes_ok = set(counts) == set(REPORT)

    check(
        "DQ reason codes",
        codes_ok,
        str(sorted(counts))
    )

    if codes_ok:

        raw_count = counts["R0_INPUT_RAW"]

        kept = counts["KEPT_CURATED"]

        rule_prefixes = tuple(
            "R" + str(i) + "_"
            for i in range(1, 8)
        )

        dropped = sum(
            counts[code]

            for code in REPORT

            if code.startswith(rule_prefixes)
        )

        print("\nDATA QUALITY RECONCILIATION")

        for code in REPORT:

            percentage = (
                counts[code] / raw_count * 100
                if raw_count
                else 0
            )

            print(
                f"{code:26} "
                f"{counts[code]:>13,} "
                f"{percentage:8.3f}%"
            )

        check(
            "DQ reconciliation",

            raw_count == kept + dropped
            and raw_count > 0
            and min(counts.values()) >= 0,

            f"{dropped:,} + "
            f"{kept:,} = "
            f"{raw_count:,}"
        )

        # Compare actual output against Week 2 report

        if args.compare_report:

            for code, expected in REPORT.items():

                check(
                    f"Report snapshot {code}",
                    counts[code] == expected,
                    f"Actual {counts[code]:,}; "
                    f"Report {expected:,}"
                )

    print(
        "\nSKIP Parquet row counts / SUM(trip_count): "
        "S3 file listing cannot verify row counts."
    )

    print(
        "Use existing Spark logs or Athena in Week 3; "
        "do not launch EMR for this check."
    )

    print(
        "S3 VALIDATION:",
        "PASS" if not errors else "FAIL"
    )

    return int(bool(errors))


if __name__ == "__main__":

    try:

        sys.exit(main())

    except (
        subprocess.CalledProcessError,
        OSError,
        ValueError,
        KeyError
    ) as exc:

        print(
            "VALIDATION FAILED:",
            exc,
            file=sys.stderr
        )

        if isinstance(
            exc,
            subprocess.CalledProcessError
        ):

            print(
                exc.stderr.decode(
                    "utf-8",
                    errors="replace"
                ),
                file=sys.stderr
            )

        sys.exit(1)