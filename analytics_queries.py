from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("ClinicalTrials Analytics").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# ── Load tables ────────────────────────────────────────────
fact = spark.read.parquet("/opt/airflow/output/fact_clinical_trials")
dim_trial = spark.read.parquet("/opt/airflow/output/dim_trial")
dim_sponsor = spark.read.parquet("/opt/airflow/output/dim_sponsor")

# ── Star schema join ───────────────────────────────────────
joined = fact \
    .join(dim_trial, on="trial_id", how="left") \
    .join(dim_sponsor, on="sponsor_id", how="left")

# ── Analytics queries ──────────────────────────────────────
print("=== Trials by Phase ===")
joined.groupBy("phase").count() \
    .orderBy("count", ascending=False).show()

print("=== Trials by Status ===")
joined.groupBy("status").count() \
    .orderBy("count", ascending=False).show()

print("=== Trials by Country ===")
joined.groupBy("location_country").count() \
    .orderBy("count", ascending=False).show(10)

print("=== Trials by Intervention Type ===")
joined.groupBy("intervention_type").count() \
    .orderBy("count", ascending=False).show()

print("=== Top 10 Sponsors ===")
joined.groupBy("name").count() \
    .orderBy("count", ascending=False).show(10, truncate=40)

print("=== Avg Trial Duration by Phase (days) ===")
joined.withColumn(
    "duration_days",
    F.datediff(F.col("completion_date"), F.col("start_date"))
).groupBy("phase").agg(
    F.round(F.avg("duration_days"), 0).alias("avg_duration_days")
).orderBy("avg_duration_days", ascending=False).show()

spark.stop()