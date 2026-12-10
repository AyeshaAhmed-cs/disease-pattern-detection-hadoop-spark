import org.apache.spark.sql.functions._
import org.apache.spark.sql.DataFrame
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.{StringIndexer, VectorAssembler}
import org.apache.spark.ml.classification.{LogisticRegression, RandomForestClassifier}
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator

val HDFS = "hdfs://localhost:9000"
val df = spark.read.parquet(s"$HDFS/healthcare/clean/conditions")

def flag(word: String) = max(when(lower(col("disease")).contains(word), 1).otherwise(0))
val feat = (df.groupBy("patient_id", "age", "gender").agg(
    flag("hypertension").as("hypertension"), flag("obesity").as("obesity"),
    flag("asthma").as("asthma"), flag("hyperlipidemia").as("hyperlipidemia"),
    flag("diabetes mellitus").as("label"))
  .withColumn("label", col("label").cast("double")))

println("=== Class balance ===")
feat.groupBy("label").count().show()
val Array(train, test) = feat.randomSplit(Array(0.8, 0.2), seed = 7L)

val idx = new StringIndexer().setInputCol("gender").setOutputCol("gender_idx")
val asm = new VectorAssembler()
  .setInputCols(Array("age", "gender_idx", "hypertension", "obesity", "asthma", "hyperlipidemia"))
  .setOutputCol("features")
val aucEval = new BinaryClassificationEvaluator().setLabelCol("label").setMetricName("areaUnderROC")

def report(name: String, pred: DataFrame): Unit = {
  val tp = pred.filter("label = 1 AND prediction = 1").count().toDouble
  val fp = pred.filter("label = 0 AND prediction = 1").count().toDouble
  val fn = pred.filter("label = 1 AND prediction = 0").count().toDouble
  val tn = pred.filter("label = 0 AND prediction = 0").count().toDouble
  val accuracy  = (tp + tn) / (tp + tn + fp + fn)
  val precision = if (tp + fp > 0) tp / (tp + fp) else 0.0
  val recall    = if (tp + fn > 0) tp / (tp + fn) else 0.0
  println(f"\n--- $name ---")
  println(f"AUC       = ${aucEval.evaluate(pred)}%.3f")
  println(f"Accuracy  = $accuracy%.3f")
  println(f"Precision = $precision%.3f   (diabetes class)")
  println(f"Recall    = $recall%.3f   (diabetes class)")
  println(s"Confusion matrix: TP=${tp.toInt} FP=${fp.toInt} FN=${fn.toInt} TN=${tn.toInt}")
}

val lrPred = new Pipeline().setStages(Array(idx, asm, new LogisticRegression().setLabelCol("label"))).fit(train).transform(test)
report("Logistic Regression", lrPred)

val rfPred = new Pipeline().setStages(Array(idx, asm, new RandomForestClassifier().setLabelCol("label").setNumTrees(50).setSeed(7L))).fit(train).transform(test)
report("Random Forest", rfPred)
