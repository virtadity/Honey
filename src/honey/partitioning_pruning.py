import time
from pyspark.sql import SparkSession
import pyspark.sql.functions as f
from timeit import timeit


def main():
    spark = (
        SparkSession.builder.appName("PySparkOptimization")
        .master("spark://spark-master:7077")
        .config("spark.driver.host", "spark-client")
        .getOrCreate()
    )

    trips = spark.read.parquet("/opt/spark/data/raw/yellow_tripdata_2024-01.parquet")
    zones = spark.read.csv("/opt/spark/data/raw/taxi-zone-lookup.csv", header=True, inferSchema=True)

    try:
        run_partitioning_pruning_benchmark(spark, trips, zones)

    finally:
        time.sleep(60)
        spark.stop()


def run_partitioning_pruning_benchmark(spark, trips, zones):
    df_many_partitions = trips.repartition(150)

    df_many_partitions.write.mode("overwrite").parquet("/opt/spark/data/test_small_files")
    reading_time = timeit(lambda: spark.read.parquet("/opt/spark/data/test_small_files"))
    print(f"Small Files Problem Time: {reading_time:.4f}")

    trips.coalesce(4).write.mode("overwrite").partitionBy("payment_type").parquet("/opt/spark/data/test_optimal")
    reading_time = timeit(lambda: spark.read.parquet("/opt/spark/data/test_small_files"))
    print(f"Fix by coalesce and partitionBy: {reading_time:.4f}")

