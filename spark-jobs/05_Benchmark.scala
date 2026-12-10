import org.apache.spark.sql.functions._
val HDFS = "hdfs://localhost:9000"
val RAW = s"$HDFS/healthcare/raw"; val CLEAN = s"$HDFS/healthcare/clean"

def time(block: => Unit): Double = { val t0 = System.nanoTime(); block; (System.nanoTime() - t0) / 1e9 }
def avgOf3(block: => Unit): Double = { block; (1 to 3).map(_ => time(block)).sum / 3 }
def out(name: String, s: Double): Unit = println(f"RESULT|$name|$s%.3f")

def csv(t: String)     = spark.read.option("header", "true").csv(s"$RAW/$t.csv")
def parquet(p: String) = spark.read.parquet(s"$CLEAN/$p")

out("A1 group-by disease (CSV)",     avgOf3 { csv("conditions").groupBy("DESCRIPTION").count().collect() })
out("A2 group-by disease (Parquet)", avgOf3 { parquet("conditions").groupBy("disease").count().collect() })

out("B1 join + aggregate (CSV)",
  avgOf3 { csv("conditions").join(csv("patients"), col("PATIENT") === col("Id")).groupBy("GENDER", "DESCRIPTION").count().collect() })
out("B2 join + aggregate (Parquet)",
  avgOf3 { parquet("conditions").groupBy("gender", "disease").count().collect() })

out("C1 filter year=2020 (Parquet, partition pruning)", avgOf3 { parquet("conditions").filter(col("year") === 2020).count() })
out("C2 filter on non-partition column (Parquet)",       avgOf3 { parquet("conditions").filter(col("month") === 6).count() })

System.exit(0)
