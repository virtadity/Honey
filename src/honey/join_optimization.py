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
        run_join_benchmarks(spark, trips, zones)

    finally:
        time.sleep(60)
        spark.stop()


def run_join_benchmarks(spark, trips, zones):
    run_sort_merge_join_benchmark(spark, trips, zones)
    run_broadcast_hash_join_benchmark(trips, zones)


def run_sort_merge_join_benchmark(spark, trips, zones):
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    joined_sort_merge_trips_zones = trips.join(zones, trips.PULocationID == zones.LocationID, "left")
    joined_sort_merge_trips_zones.explain(mode="formatted")

    join_sort_merge_time = timeit(lambda : run_join(joined_sort_merge_trips_zones), number=1)
    print(f"Join sort merge time: {join_sort_merge_time:.4f}")

    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "true")


def run_join(dataframe):
    dataframe.write.format("noop").mode("overwrite").save()


def run_broadcast_hash_join_benchmark(trips, zones):
    joined_broadcast_hash_trips_zones = trips.join(f.broadcast(zones), trips.PULocationID == zones.LocationID, "left")
    joined_broadcast_hash_trips_zones.explain(mode="formatted")
    join_broadcast_hash_time = timeit(lambda : run_join(joined_broadcast_hash_trips_zones), number=1)
    print(f"Join broadcast hash time: {join_broadcast_hash_time:.4f}")
