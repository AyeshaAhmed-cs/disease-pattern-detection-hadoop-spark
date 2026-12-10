val HDFS = "hdfs://localhost:9000"
spark.read.parquet(s"$HDFS/healthcare/clean/conditions").filter("disease LIKE '%(disorder)%'").createOrReplaceTempView("conditions")

def q(title: String, sql: String): Unit = { println(s"\n=== $title ==="); spark.sql(sql).show(30, false) }

val AGE = "CASE WHEN age<18 THEN '0-17' WHEN age<40 THEN '18-39' WHEN age<65 THEN '40-64' ELSE '65+' END"

q("Top 10 diseases (distinct patients)",
  "SELECT disease, COUNT(DISTINCT patient_id) AS patients FROM conditions GROUP BY disease ORDER BY patients DESC LIMIT 10")

q("Diabetes mellitus by age group and gender",
  s"""SELECT $AGE AS age_group, gender, COUNT(DISTINCT patient_id) AS patients
      FROM conditions WHERE LOWER(disease) LIKE '%diabetes mellitus%'
      GROUP BY 1, 2 ORDER BY 1, 2""")

q("Hypertension by age group",
  s"""SELECT $AGE AS age_group, COUNT(DISTINCT patient_id) AS patients
      FROM conditions WHERE LOWER(disease) LIKE '%hypertension%' GROUP BY 1 ORDER BY 1""")

q("Diabetes mellitus by city (region)",
  """SELECT city, COUNT(DISTINCT patient_id) AS patients
     FROM conditions WHERE LOWER(disease) LIKE '%diabetes mellitus%' GROUP BY city ORDER BY patients DESC""")

q("Seasonality: respiratory conditions by month",
  """SELECT month, COUNT(*) AS cases FROM conditions
     WHERE LOWER(disease) LIKE '%bronchitis%' OR LOWER(disease) LIKE '%sinusitis%' OR LOWER(disease) LIKE '%pharyngitis%'
     GROUP BY month ORDER BY month""")

q("Yearly trend of the 5 most common diseases",
  """SELECT year, disease, COUNT(DISTINCT patient_id) AS patients FROM conditions
     WHERE disease IN (SELECT disease FROM conditions GROUP BY disease ORDER BY COUNT(DISTINCT patient_id) DESC LIMIT 5)
     GROUP BY year, disease ORDER BY disease, year""")

q("Disease prevalence (%) by age group",
  s"""WITH g AS (SELECT $AGE AS age_group, COUNT(DISTINCT patient_id) AS total FROM conditions GROUP BY 1),
           d AS (SELECT $AGE AS age_group, disease, COUNT(DISTINCT patient_id) AS n FROM conditions GROUP BY 1, 2)
      SELECT d.age_group, d.disease, ROUND(100.0 * d.n / g.total, 1) AS pct
      FROM d JOIN g USING (age_group) ORDER BY d.age_group, pct DESC""")
