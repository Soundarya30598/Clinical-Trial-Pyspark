from pyspark.sql import SparkSession
from pyspark.sql import functions as F
import uuid

spark = SparkSession.builder \
    .appName("ClinicalTrials Modeling") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ── Read raw data ──────────────────────────────────────────
df = spark.read.option("multiline", "true").json(
    "/opt/airflow/data/trials_raw.json"
)

# ── Flatten nested API v2 structure ───────────────────────
df = df.select(
    F.col("protocolSection.identificationModule.nctId").alias("NCTId"),
    F.col("protocolSection.identificationModule.officialTitle").alias("OfficialTitle"),
    F.col("protocolSection.statusModule.overallStatus").alias("Status"),
    F.col("protocolSection.statusModule.startDateStruct.date").alias("StartDate"),
    F.col("protocolSection.statusModule.completionDateStruct.date").alias("CompletionDate"),
    F.col("protocolSection.designModule.phases")[0].alias("Phase"),
    F.col("protocolSection.designModule.studyType").alias("StudyType"),
    F.col("protocolSection.sponsorCollaboratorsModule.leadSponsor.name").alias("SponsorName"),
    F.col("protocolSection.conditionsModule.conditions")[0].alias("Condition"),
    F.col("protocolSection.armsInterventionsModule.interventions")[0]["type"].alias("InterventionType"),
    F.col("protocolSection.contactsLocationsModule.locations")[0]["country"].alias("LocationCountry"),
)

# ── Clean & normalize ──────────────────────────────────────
df = df.dropDuplicates(["NCTId"]) \
       .withColumn("start_date",      F.to_date("StartDate")) \
       .withColumn("completion_date", F.to_date("CompletionDate")) \
       .withColumn("phase",           F.trim(F.col("Phase"))) \
       .withColumn("status",          F.trim(F.col("Status")))

# ── Surrogate key for sponsor ──────────────────────────────
udf_uuid = F.udf(lambda x: str(uuid.uuid5(uuid.NAMESPACE_DNS, x or "")))
df = df.withColumn("sponsor_id", udf_uuid(F.col("SponsorName")))

# ── dim_trial ──────────────────────────────────────────────
dim_trial = df.select(
    F.col("NCTId").alias("trial_id"),
    F.col("OfficialTitle").alias("title"),
    F.col("StudyType").alias("study_type"),
    F.col("InterventionType").alias("intervention_type")
).dropDuplicates(["trial_id"])

# ── dim_sponsor ────────────────────────────────────────────
dim_sponsor = df.select(
    F.col("sponsor_id"),
    F.col("SponsorName").alias("name")
).dropDuplicates(["sponsor_id"])

# ── fact table ─────────────────────────────────────────────
fact = df.select(
    F.col("NCTId").alias("trial_id"),
    F.col("sponsor_id"),
    F.col("start_date"),
    F.col("completion_date"),
    F.col("phase"),
    F.col("status"),
    F.col("LocationCountry").alias("location_country")
)

# ── Write as Parquet (partitioned) ─────────────────────────
OUTPUT = "/opt/airflow/output"

fact.write.mode("overwrite") \
    .partitionBy("location_country") \
    .parquet(f"{OUTPUT}/fact_clinical_trials")

dim_trial.write.mode("overwrite") \
    .parquet(f"{OUTPUT}/dim_trial")

dim_sponsor.write.mode("overwrite") \
    .parquet(f"{OUTPUT}/dim_sponsor")

print("✅ Modeling complete.")
spark.stop()