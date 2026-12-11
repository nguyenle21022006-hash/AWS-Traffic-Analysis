import sys
from pyspark.sql import SparkSession

def main():
    if len(sys.argv) < 2:
        print("Usage: spark-submit test_s3_access.py <S3_BUCKET_NAME>")
        sys.exit(1)

    bucket = sys.argv[1]
    spark = SparkSession.builder.appName("Week1_EMR_S3_Feasibility_Test").getOrCreate()

    data = [("EMR_Check", "us-east-1", "SUCCESS")]
    df = spark.createDataFrame(data, ["check_name", "region", "status"])
    output_path = f"s3://{bucket}/curated/_week1_connectivity_test/"

    df.write.mode("overwrite").parquet(output_path)
    read_back = spark.read.parquet(output_path)

    print("=== SO DONG DOC LAI TU S3 PARQUET ===", read_back.count())
    read_back.show()

    spark.stop()

if __name__ == "__main__":
    main()