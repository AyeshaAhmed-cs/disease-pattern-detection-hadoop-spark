import org.apache.spark.sql.functions._
import org.apache.spark.sql.DataFrame

val HDFS  = "hdfs://localhost:9000"
val RAW   = s"$HDFS/healthcare/raw"
val CLEAN = s"$HDFS/healthcare/clean"

def readCsv(table: String): DataFrame =
  spark.read.option("header", "true").option("inferSchema", "true").csv(s"$RAW/$table.csv")

val patientsRaw   = readCsv("patients")
val conditionsRaw = readCsv("conditions")
val encountersRaw = readCsv("encounters")

println("=== ROW COUNTS BEFORE CLEANING ===")
Seq(("patients", patientsRaw), ("conditions", conditionsRaw), ("encounters", encountersRaw))
  .foreach { case (n, d) => println(s"$n: ${d.count()} rows") }

def nullReport(name: String, d: DataFrame): Unit = {
  val exprs = d.columns.map(c => sum(when(col(c).isNull, 1).otherwise(0)).as(c))
  println(s"--- null counts in $name")
  d.agg(exprs.head, exprs.tail: _*).show(false)
}
nullReport("patients", patientsRaw)
nullReport("conditions", conditionsRaw)

val patients = (patientsRaw
  .select(col("Id").as("patient_id"), to_date(col("BIRTHDATE")).as("birth"),
          col("GENDER").as("gender"), col("STATE").as("state"), col("CITY").as("city"))
  .na.drop(Seq("patient_id", "birth"))
  .dropDuplicates("patient_id")
  .withColumn("age", floor(datediff(current_date(), col("birth")) / 365.25).cast("int"))
  .filter(col("age").between(0, 120)))

val conditions = (conditionsRaw
  .select(col("PATIENT").as("patient_id"), to_date(col("START")).as("start"), trim(col("DESCRIPTION")).as("disease"))
  .na.drop(Seq("patient_id", "start", "disease"))
  .dropDuplicates())

val clean = (conditions.join(patients, "patient_id")
  .withColumn("month", month(col("start")))
  .withColumn("year",  year(col("start")))
  .select("patient_id", "start", "disease", "birth", "gender", "state", "city", "age", "month", "year"))

patients.write.mode("overwrite").parquet(s"$CLEAN/patients")
clean.write.mode("overwrite").partitionBy("year").parquet(s"$CLEAN/conditions")

val back = spark.read.parquet(s"$CLEAN/conditions")
println("=== VALIDATION AFTER CLEANING ===")
println(s"clean condition rows : ${back.count()}")
println(s"distinct patients    : ${back.select("patient_id").distinct().count()}")
println(s"distinct diseases    : ${back.select("disease").distinct().count()}")
println(s"orphan conditions (no matching patient): ${conditions.join(patients, Seq("patient_id"), "left_anti").count()}")
back.groupBy("year").count().orderBy("year").show(50)
