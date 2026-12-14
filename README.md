# Honey project


### Overview

This repository contains a hands-on engineering benchmark suite exploring Apache Spark internal execution mechanics, Catalyst Optimizer behavior, and performance tuning on a containerized standalone cluster.
Using real-world NYC Taxi & Limousine Commission (TLC) trip records, this project reproduces common big data bottlenecks—heavy network shuffles, data skew, and the small files problem—and demonstrates measurable speedups through architectural and configuration optimizations.


### Cluster Architecture

The testing environment is deployed via Docker Compose using official apache/spark:3.5.10-python3 images to simulate a resource-constrained production cluster:
<br>• spark-master: Cluster coordinator and resource manager (Web UI exposed on localhost:8080).
<br>• spark-worker: Execution node strictly constrained to 2 CPU cores and 2 GB RAM to surface memory pressure, shuffle overhead, and disk spills early.
<br>• spark-client: Driver node executing spark-submit workloads and hosting the application Spark UI (localhost:4040).

### Source data

	• Data Source: NYC Taxi & Limousine Commission (TLC) Trip Record Data (Public Domain / NYC Open Data)


### Benchmark Results

All execution times were measured end-to-end using Spark's .write.format("noop") sink to force full DAG evaluation without disk write I/O distortion, and verified against Spark UI stage metrics.

| Optimization Scenario |               Baseline Strategy               |               Optimized Strategy                | Baseline Time | Optimized Time |           Speed            |
|:---------------------:|:---------------------------------------------:|:-----------------------------------------------:|:-------------:|:--------------:|:--------------------------:|
|   1. Join Strategy    | SortMergeJoin (Shuffle + Sort on both tables) |       BroadcastHashJoin via F.broadcast()       |    12.47s     |     3.27s      |            3.8x            |
| 2. Data Skew Handling |       Skewed SortMergeJoin without AQE        |  Adaptive Query Execution (AQE) & Key Salting   |       _       |  5.00s saved   | Significant tail reduction |
|   3. Storage & I/O    |  150 small Parquet files (repartition(150))   | coalesce(4) + partitionBy() (Partition Pruning) |     2.36s     |     0.45s      |            5.2x            |



### Key Engineering Takeaways

<br>• Eliminating Network Shuffles (BroadcastHashJoin): Forcing a broadcast join on dimension lookup tables eliminates Exchange and Sort stages on the fact table, cutting execution time by nearly 4x even on moderate datasets.
<br>• Mitigating Data Skew (AQE vs. Salting): Inspecting Summary Metrics in Spark UI reveals straggler tasks caused by skewed keys. Enabling AQE dynamically splits skewed partitions at runtime without the memory overhead of manual key salting.
<br>• Solving the Small Files Problem & Partition Pruning: Compacting partitions with coalesce() before writing and partitioning on disk via "partitionBy" dramatically reduces metadata listing overhead. Execution plans confirm active PartitionFilters inside FileScan parquet, reducing read latency by 5.2x.


### Quick Start

1. Clone the repository and prepare data:
Download a monthly Yellow Taxi .parquet file and taxi_zone_lookup.csv from the NYC TLC Trip Record Data portal into the data/raw directory.
2. Spin up the Spark cluster:
```bash 
docker compose up -d
```
3. Run any benchmark script via spark-submit:
```bash
docker exec -it spark-client /opt/spark/bin/spark-submit /opt/spark/src/honey/01_join_optimization.py
```
4. Inspect execution plans and metrics:
Open http://localhost:8080 for the Cluster Master UI and http://localhost:4040 while a job is running for detailed DAGs, SQL plans, and Shuffle/Spill metrics.