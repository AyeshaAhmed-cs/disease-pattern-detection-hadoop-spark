import org.apache.spark.sql.functions._
import org.apache.spark.ml.fpm.FPGrowth
import org.apache.spark.ml.feature.{VectorAssembler, StringIndexer, StandardScaler}
import org.apache.spark.ml.clustering.KMeans
import org.apache.spark.ml.evaluation.ClusteringEvaluator

val HDFS = "hdfs://localhost:9000"
val df = spark.read.parquet(s"$HDFS/healthcare/clean/conditions").filter(lower(col("disease")).contains("(disorder)")).cache()

val tx = df.groupBy("patient_id").agg(collect_set("disease").as("items"))
val fpModel = new FPGrowth().setItemsCol("items").setMinSupport(0.05).setMinConfidence(0.3).fit(tx)

println("=== Frequent disease combinations (2 or more diseases) ===")
fpModel.freqItemsets.filter(size(col("items")) >= 2).orderBy(desc("freq")).show(15, false)

println("=== Association rules (strongest lift first) ===")
fpModel.associationRules.filter(size(col("antecedent")) <= 2 && size(col("consequent")) === 1)
  .select("antecedent", "consequent", "support", "confidence", "lift")
  .orderBy(desc("lift")).show(15, false)
fpModel.associationRules.write.mode("overwrite").parquet(s"$HDFS/healthcare/results/rules")

val patientTab = df.groupBy("patient_id", "age", "gender").agg(countDistinct("disease").as("n_conditions"))
val indexed    = new StringIndexer().setInputCol("gender").setOutputCol("gender_idx").fit(patientTab).transform(patientTab)
val assembled  = new VectorAssembler().setInputCols(Array("age", "gender_idx", "n_conditions")).setOutputCol("raw").transform(indexed)
val scaled     = new StandardScaler().setInputCol("raw").setOutputCol("features").setWithMean(true).fit(assembled).transform(assembled)

val evaluator = new ClusteringEvaluator().setFeaturesCol("features")
val scores = (2 to 6).map { k =>
  val m = new KMeans().setK(k).setSeed(1L).setFeaturesCol("features").fit(scaled)
  (k, evaluator.evaluate(m.transform(scaled)))
}
scores.foreach { case (k, s) => println(f"k=$k  silhouette=$s%.4f") }
val bestK = scores.maxBy(_._2)._1
println(s"Chosen k = $bestK (highest silhouette)")

val clustered = new KMeans().setK(bestK).setSeed(1L).setFeaturesCol("features").fit(scaled).transform(scaled)
println("=== Cluster profiles ===")
clustered.groupBy("prediction")
  .agg(count("*").as("patients"), round(avg("age"), 1).as("avg_age"), round(avg("n_conditions"), 2).as("avg_conditions"))
  .orderBy("prediction").show()
clustered.select("patient_id", "age", "gender", "n_conditions", "prediction")
  .write.mode("overwrite").parquet(s"$HDFS/healthcare/results/clusters")
