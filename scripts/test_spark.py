from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("TV2_Week2_Spark_Test")
    .getOrCreate()
)

print("Spark version:", spark.version)

data = [
    (1, "Manhattan"),
    (2, "Queens"),
    (3, "Brooklyn")
]

df = spark.createDataFrame(data, ["ID", "Borough"])

df.show()

print("Total rows:", df.count())
print("SPARK TEST: SUCCESS")

spark.stop()