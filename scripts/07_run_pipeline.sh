#!/bin/bash
set -e
for job in 01_Etl 02_Analytics 03_Patterns 04_RiskModel; do
  echo "################ $job ################"
  spark-shell -i spark-jobs/$job.scala < /dev/null 2>&1 | tee "results/$job.log"
done
echo "Hive tables:"; spark-sql --master yarn --conf spark.sql.catalogImplementation=hive -f sql/hive_tables.sql 2>&1 | tee results/hive.log
