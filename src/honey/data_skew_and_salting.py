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
        run_skew_and_salting_benchmarks(spark, trips, zones)

    finally:
        time.sleep(60)
        spark.stop()


def run_skew_and_salting_benchmarks(spark, trips, zones):
    run_skew_benchmark(spark, trips, zones)
    run_salting_benchmark(trips, zones)
    run_aqe_benchmark(spark, trips, zones)


def run_skew_benchmark(spark, trips, zones):
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

    join_without_salting_trips_zones = trips.join(zones, trips.PULocationID == zones.LocationID, "left")

    join_without_salting_time = timeit(lambda: run_join(join_without_salting_trips_zones), number=1)
    print(f"Skew join time: {join_without_salting_time:.4f}")


def run_join(dataframe):
    dataframe.write.format("noop").mode("overwrite").save()


def run_salting_benchmark(trips, zones):
    trips_salted = trips.withColumn(
        "salted_key",
        f.concat(
            f.col("PULocationID"),
            f.lit("_"),
            (f.rand(42) * 10).cast("Integer"),
        ),
    )

    zones_salted = zones.withColumn(
        "salt", f.explode(f.array([f.lit(i) for i in range(10)]))
    ).withColumn(
        "salted_key", f.concat(f.col("LocationID"), f.lit("_"), f.col("salt"))
    )

    join_salted = trips_salted.join(zones_salted, trips_salted.salted_key == zones_salted.salted_key)
    join_salting_time = timeit(lambda: run_join(join_salted), number=1)
    print(f"Salting join time: {join_salting_time:.4f}")


def run_aqe_benchmark(spark, trips, zones):
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")

    join_aqe = trips.join(zones, trips.PULocationID == zones.LocationID)
    join_aqe_time = timeit(lambda: run_join(join_aqe), number=1)
    print(f"Join вместе с AQE: {join_aqe_time:.4f}")

