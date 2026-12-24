import argparse
import platform
import sys

import pyspark
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(
        description="TV2 Week 2 Spark Test"
    )

    parser.add_argument(
        "--master",
        default="local[2]"
    )

    parser.add_argument(
        "--expect-spark"
    )

    args = parser.parse_args()

    print("Python:", platform.python_version())
    print("PySpark package:", pyspark.__version__)

    spark = (
        SparkSession.builder
        .master(args.master)
        .appName("TV2_Week2_Spark_Test")
        .getOrCreate()
    )

    try:
        print("Spark runtime:", spark.version)

        print(
            "Java:",
            spark.sparkContext._jvm.java.lang.System
            .getProperty("java.version")
        )

        print("Master:", spark.sparkContext.master)

        print(
            "ANSI mode:",
            spark.conf.get("spark.sql.ansi.enabled")
        )

        print(
            "Hadoop:",
            spark.sparkContext._jvm.org.apache.hadoop
            .util.VersionInfo.getVersion()
        )

        data = [
            (1, "Manhattan"),
            (2, "Queens"),
            (3, "Brooklyn")
        ]

        df = spark.createDataFrame(
            data,
            ["ID", "Borough"]
        )

        df.show()

        count = df.count()

        assert count == 3, (
            f"Expected 3 rows, got {count}"
        )

        print("Total rows:", count)

        if args.expect_spark:
            assert spark.version.startswith(
                args.expect_spark
            ), f"Unexpected Spark version: {spark.version}"

        print("SPARK TEST: SUCCESS")

        return 0

    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())