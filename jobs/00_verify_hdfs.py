"""Read a clearly-labeled environment probe through Spark + HDFS (NOT research data)."""
from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("VerifySparkReadsHDFS")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
uri = "hdfs://namenode:8020/bigdata/smoke/probe.txt"
frame = spark.read.text(uri)
print("SMOKE_TEST_SOURCE:", uri)
print("SMOKE_TEST_ROW_COUNT:", frame.count())
frame.show(truncate=False)
assert frame.count() == 1, "Environment probe must contain exactly one line."
spark.stop()
