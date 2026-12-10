CREATE DATABASE IF NOT EXISTS healthcare;
USE healthcare;

DROP TABLE IF EXISTS conditions;
CREATE EXTERNAL TABLE conditions (
  patient_id STRING, start DATE, disease STRING, birth DATE,
  gender STRING, state STRING, city STRING, age INT, month INT
)
PARTITIONED BY (year INT)
STORED AS PARQUET
LOCATION 'hdfs://localhost:9000/healthcare/clean/conditions';
MSCK REPAIR TABLE conditions;

DROP TABLE IF EXISTS patients;
CREATE EXTERNAL TABLE patients (
  patient_id STRING, birth DATE, gender STRING, state STRING, city STRING, age INT
)
STORED AS PARQUET
LOCATION 'hdfs://localhost:9000/healthcare/clean/patients';

SHOW TABLES;

SELECT year, COUNT(*) AS records FROM conditions GROUP BY year ORDER BY year;

SELECT p.city, COUNT(DISTINCT c.patient_id) AS diabetes_patients
FROM conditions c JOIN patients p ON c.patient_id = p.patient_id
WHERE LOWER(c.disease) LIKE '%diabetes mellitus%'
GROUP BY p.city ORDER BY diabetes_patients DESC;
