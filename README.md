# Disease Pattern Detection Using Hadoop and Spark

Big Data Analytics Lab project, Bahria University (BS CS, Fall 2026).
Implemented by Ayesha Ahmed (02-134232-037).

## Overview

A big data pipeline that finds disease patterns in synthetic patient records
generated with [Synthea](https://github.com/synthetichealth/synthea).
Everything is written in **Scala, Spark SQL / HiveQL and Bash**.

## Stack

- Hadoop 3.3.6 (HDFS + YARN), pseudo-distributed on WSL2 Ubuntu 22.04
- Spark 3.5.1 (Scala 2.12) running on YARN
- Hive external tables over Parquet
- Apache Zeppelin 0.11.1 for the interactive dashboard

## Pipeline

| Step | File | What it does |
|------|------|--------------|
| 1 | `spark-jobs/01_Etl.scala` | Reads raw CSVs, data-quality report, cleans and joins, writes Parquet partitioned by year |
| 2 | `spark-jobs/02_Analytics.scala` | Descriptive analytics with Spark SQL |
| 3 | `spark-jobs/03_Patterns.scala` | FP-Growth association rules and K-Means patient clustering |
| 4 | `spark-jobs/04_RiskModel.scala` | Diabetes risk models: Logistic Regression and Random Forest |
| 5 | `spark-jobs/05_Benchmark.scala` | Performance benchmarks |
| - | `sql/hive_tables.sql` | Hive external tables over the Parquet data |
| - | `scripts/06_benchmark_run.sh` | Runs the benchmarks |
| - | `scripts/07_run_pipeline.sh` | Runs the pipeline end to end |

Benchmark timings are in `docs/benchmark_results.csv`.

## Results

- 1,177 patients, 41,123 conditions and 66,207 encounters loaded; 266 distinct diseases
- Parquet output partitioned into 102 year partitions
- K-Means: best k = 3 (silhouette 0.607)
- Diabetes risk models (class balance 166 positive vs 1,011 negative):

| Model | AUC | Accuracy | Precision | Recall |
|-------|-----|----------|-----------|--------|
| Logistic Regression | 0.898 | 0.887 | 0.647 | 0.324 |
| Random Forest | 0.901 | 0.883 | 0.611 | 0.324 |

Recall is low (about 0.32) because the positive class is small.

## Limitations (stated honestly)

- Ran on a **single node** (laptop, WSL2), not a 3-node cluster
- Dataset is **1,177 patients** (Massachusetts only), not 100k+
- HDFS replication factor is 1
- Benchmarks compare 1, 2 and 4 local cores and YARN executors, not a real multi-node cluster
- On this small dataset, CSV was faster than Parquet and local mode faster than YARN, because job startup time dominates. The advantages of Parquet and a cluster appear at much larger data sizes.

## How to run

1. Start the services: `start-dfs.sh` and `start-yarn.sh`
2. Generate data with Synthea and put the CSVs in HDFS
3. Run the pipeline: `bash scripts/07_run_pipeline.sh`
   (or run each job with `spark-shell -i spark-jobs/01_Etl.scala`, and so on)
4. Create the Hive tables with `sql/hive_tables.sql`
