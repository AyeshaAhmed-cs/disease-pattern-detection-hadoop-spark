# Demo steps: starting everything from scratch

Use these steps after a restart or after closing the terminal.
The data stays on disk, but the services stop and must be started again.

**Rules for a smooth demo:**
- Type one command at a time and wait for it to finish.
- Keep one Ubuntu window open the whole time. If every window is closed, WSL shuts down and Hadoop stops; start again from step 2.
- A Spark job has finished when the "Welcome to Spark" banner appears after the results. The shell is then waiting for input: type `:quit` (with the colon). Ctrl+C does not exit an idle Spark shell; Ctrl+D does.

## 1. Open Ubuntu

In Windows PowerShell:

```
wsl -d UbuntuHadoop -u ayesha
```

The prompt should read `ayesha@...:~$`.

## 2. Start Hadoop (HDFS and YARN)

SSH must be started first. Hadoop uses it to start its services.

```
sudo service ssh start
```
```
start-dfs.sh
```
```
start-yarn.sh
```
```
jps
```

`jps` must list: NameNode, DataNode, SecondaryNameNode, ResourceManager, NodeManager.
If you see "Connection refused", SSH was not started: run the first command again, then `stop-yarn.sh`, `start-dfs.sh` and `start-yarn.sh`.

## 3. Check that the data is still in HDFS

```
hdfs dfs -ls /healthcare/clean
```
```
hdfs dfs -du -h /healthcare/clean
```

Expected: `conditions` (about 1.4 MB) and `patients` (about 53 KB).

## 4. Web interfaces (open in the Windows browser)

| Service | Address |
|---------|---------|
| HDFS NameNode | http://localhost:9870 |
| HDFS file browser | http://localhost:9870/explorer.html#/healthcare/clean |
| YARN ResourceManager | http://localhost:8088 |
| Zeppelin dashboard | http://localhost:8090 (after step 7) |

## 5. Run one analysis live

Do not re-run `01_Etl.scala` in the demo, because it rewrites the cleaned data.

```
cd ~/disease-pattern-project
```
```
spark-shell -i spark-jobs/02_Analytics.scala
```

The results scroll past and the "Welcome to Spark" banner appears at the bottom. That means the job has finished. Type:

```
:quit
```

Optional, the same way (one at a time, `:quit` after each):

```
spark-shell -i spark-jobs/03_Patterns.scala
```
```
spark-shell -i spark-jobs/04_RiskModel.scala
```

## 6. Hive tables (optional, test once before the demo)

```
spark-sql --conf spark.sql.catalogImplementation=hive -f sql/hive_tables.sql
```

## 7. Zeppelin dashboard

If the laptop is slow, run `stop-yarn.sh` first.

```
~/zeppelin/bin/zeppelin-daemon.sh start
```

Wait about 30 seconds, then open http://localhost:8090.
Open the "Disease Pattern Dashboard" note and **run the first paragraph
("views ready") before any chart**.

## 8. Shut down cleanly

```
~/zeppelin/bin/zeppelin-daemon.sh stop
```
```
stop-yarn.sh
```
```
stop-dfs.sh
```

## Notes

- Single-node setup (WSL2), 1,177 patients, HDFS replication factor 1.
- The first run of a job after startup is slower because Spark has to start up.
- Screenshots of every stage are in the evidence document, in case a live run fails.
