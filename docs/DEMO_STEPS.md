# Demo steps: starting everything from scratch

Use these steps after a restart or after closing the terminal.
The data stays on disk, but the services stop and must be started again.

## 1. Open Ubuntu

In Windows PowerShell:

```
wsl -d UbuntuHadoop -u ayesha
```

The prompt should read `ayesha@...:~$`.

## 2. Start Hadoop (HDFS and YARN)

```
sudo service ssh start
start-dfs.sh
start-yarn.sh
jps
```

`jps` must list: NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager.

## 3. Check that the data is still in HDFS

```
hdfs dfs -ls /healthcare/clean
hdfs dfs -du -h /healthcare/clean
```

Expected: `conditions` (about 1.4 MB) and `patients` (about 53 KB).
If `/healthcare` is missing, the data must be regenerated and loaded again
(see `scripts/07_run_pipeline.sh`).

## 4. Web interfaces (open in the Windows browser)

| Service | Address |
|---------|---------|
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Zeppelin dashboard | http://localhost:8090 |

## 5. Run the pipeline

```
cd ~/disease-pattern-project
spark-shell -i spark-jobs/01_Etl.scala
spark-shell -i spark-jobs/02_Analytics.scala
spark-shell -i spark-jobs/03_Patterns.scala
spark-shell -i spark-jobs/04_RiskModel.scala
```

Each job ends inside the Spark shell. Type `:quit` to leave it.
To run everything in one go: `bash scripts/07_run_pipeline.sh`

## 6. Hive tables

```
spark-sql --conf spark.sql.catalogImplementation=hive -f sql/hive_tables.sql
```

## 7. Benchmarks

```
bash scripts/06_benchmark_run.sh
```

Results are saved in `docs/benchmark_results.csv`.

## 8. Zeppelin dashboard

```
~/zeppelin/bin/zeppelin-daemon.sh start
```

Wait about 30 seconds, then open http://localhost:8090.
If memory is low, run `stop-yarn.sh` before starting Zeppelin.
Open the "Disease Pattern Dashboard" note and **run the first paragraph
("views ready") before any chart**.

## 9. Shut down cleanly

```
~/zeppelin/bin/zeppelin-daemon.sh stop
stop-yarn.sh
stop-dfs.sh
```

## Notes

- This is a single-node setup (WSL2), with 1,177 patients and replication factor 1.
- The first run of a job after startup is slower because Spark has to start up.
