#!/bin/bash
OUT=../docs/benchmark_results.csv
echo "config,test,seconds" > "$OUT"
run() {
  label="$1"; shift
  echo "Running: $label"
  spark-shell "$@" -i ../spark-jobs/05_Benchmark.scala < /dev/null 2>/dev/null \
    | grep '^RESULT|' | sed 's/^RESULT|//; s/|/,/' | sed "s/^/$label,/" >> "$OUT"
}
run "local-1-core"   --master "local[1]"
run "local-2-cores"  --master "local[2]"
run "local-4-cores"  --master "local[4]"
run "yarn-1-executor"  --master yarn --conf spark.executor.instances=1 --conf spark.executor.memory=1g
run "yarn-2-executors" --master yarn --conf spark.executor.instances=2 --conf spark.executor.memory=1g
echo "Saved to $OUT"; column -s, -t "$OUT" | head -60
