from pyspark.sql import functions as F
from pyspark.sql import Window
from common import get_spark, HDFS

spark = get_spark("05_silver")

BRONZE     = f"{HDFS}/delta/bronze_inspections"
SILVER     = f"{HDFS}/delta/silver_inspections"
VIOLATIONS = f"{HDFS}/delta/silver_violations"
QUARANTINE = f"{HDFS}/delta/quarantine_inspections"
DQ_RESULTS = f"{HDFS}/delta/dq_results"
DOWNLOAD_DATE = "2026-12-13"
OUTCOMES = ["Pass", "Fail", "Pass w/ Conditions"]

bronze = spark.read.format("delta").load(BRONZE)
n_bronze = bronze.count()

# ---------- 1. Standardise values, types and missing values ----------
risk_label = F.regexp_extract("risk", r"\((\w+)\)", 1)
std = (bronze
    .withColumn("dba_name", F.trim("dba_name"))
    .withColumn("aka_name", F.coalesce(F.trim("aka_name"), F.trim("dba_name")))
    .withColumn("facility_type", F.coalesce(F.initcap(F.trim("facility_type")), F.lit("Unknown")))
    .withColumn("address", F.upper(F.trim("address")))
    .withColumn("city", F.upper(F.trim("city")))
    .withColumn("state", F.upper(F.trim("state")))
    .withColumn("zip", F.when(F.col("zip").rlike(r"^\d{5}"), F.substring("zip", 1, 5)))
    .withColumn("inspection_type", F.initcap(F.trim("inspection_type")))
    .withColumn("results", F.trim("results"))
    .withColumn("risk_level", F.regexp_extract("risk", r"Risk (\d)", 1).cast("int"))
    .withColumn("risk_label", F.when(risk_label != "", risk_label))
    .withColumn("license_no", F.when(F.col("license_no") > 0, F.col("license_no")))
    .withColumn("is_inspection_outcome", F.col("results").isin(OUTCOMES))
    .withColumn("violation_count",
                F.when(F.col("violations").isNull(), F.lit(0))
                 .otherwise(F.size(F.split("violations", r"\s+\|\s+"))))
    .drop("risk", "location"))

# ---------- 2. Duplicates ----------
# (a) the same inspection_id appears more than once
w_id = Window.partitionBy("inspection_id").orderBy(F.col("_ingest_ts").desc())
# (b) the same inspection recorded twice under different IDs
BUSINESS_KEY = ["license_no", "dba_name", "address", "inspection_date",
                "inspection_type", "results", "violations"]
w_bk = Window.partitionBy(*BUSINESS_KEY).orderBy("inspection_id")
ranked = (std.withColumn("_rn_id", F.row_number().over(w_id))
             .withColumn("_rn_bk", F.row_number().over(w_bk)))
duplicates = (ranked.filter("_rn_id > 1 OR _rn_bk > 1")
    .withColumn("dq_reasons", F.filter(F.array(
        F.when(F.col("_rn_id") > 1, F.lit("duplicate_inspection_id")),
        F.when(F.col("_rn_bk") > 1, F.lit("duplicate_record"))), lambda x: x.isNotNull()))
    .drop("_rn_id", "_rn_bk"))
deduped = ranked.filter("_rn_id = 1 AND _rn_bk = 1").drop("_rn_id", "_rn_bk")

# ---------- 3. Data quality rules ----------
rules = {
    "missing_inspection_date": F.col("inspection_date").isNull(),
    "future_inspection_date":  F.col("inspection_date") > F.lit(DOWNLOAD_DATE).cast("date"),
    "invalid_risk":            F.col("risk_level").isNull(),
    "invalid_license":         F.col("license_no").isNull(),
    "coords_outside_chicago":  F.col("latitude").isNotNull() &
                               ~(F.col("latitude").between(41.6, 42.1) &
                                 F.col("longitude").between(-87.95, -87.5)),
}
reasons = F.filter(F.array(*[F.when(c, F.lit(n)) for n, c in rules.items()]),
                   lambda x: x.isNotNull())
flagged = deduped.withColumn("dq_reasons", reasons).cache()

valid = flagged.filter(F.size("dq_reasons") == 0).drop("dq_reasons")
quarantine = flagged.filter(F.size("dq_reasons") > 0).unionByName(duplicates)

n_dedup = flagged.count()
dq_counts = flagged.agg(*[F.sum(F.when(c, 1).otherwise(0)).alias(n) for n, c in rules.items()]).first()
dup_counts = duplicates.agg(
    F.sum(F.array_contains("dq_reasons", "duplicate_inspection_id").cast("int")).alias("by_id"),
    F.sum(F.array_contains("dq_reasons", "duplicate_record").cast("int")).alias("by_record")).first()
n_dup_id = int(dup_counts["by_id"] or 0)
n_dup_rec = int(dup_counts["by_record"] or 0)
dq_rows = [(n, int(dq_counts[n]), n_dedup) for n in rules] + \
          [("duplicate_inspection_id", n_dup_id, n_bronze),
           ("duplicate_record", n_dup_rec, n_bronze)]
dq_df = (spark.createDataFrame(dq_rows, "rule string, failed_rows long, checked_rows long")
         .withColumn("failed_pct", F.round(100 * F.col("failed_rows") / F.col("checked_rows"), 3))
         .withColumn("run_ts", F.current_timestamp()))

# ---------- 4. Parse the violations field ----------
violations = (valid
    .select("inspection_id", "inspection_date", "inspection_year", "facility_type",
            "risk_level", "results",
            F.posexplode(F.split("violations", r"\s+\|\s+")).alias("violation_pos", "violation_raw"))
    .withColumn("violation_number", F.regexp_extract("violation_raw", r"^\s*(\d+)\.", 1).cast("int"))
    .withColumn("violation_desc",
                F.trim(F.regexp_extract("violation_raw", r"^\s*\d+\.\s*(.*?)\s*(- Comments:|$)", 1)))
    .withColumn("violation_comment",
                F.trim(F.regexp_extract("violation_raw", r"- Comments:\s*(.*)$", 1)))
    .drop("violation_raw"))

# ---------- 5. Write Delta tables ----------
valid.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(SILVER)
violations.write.format("delta").mode("overwrite").partitionBy("inspection_year").save(VIOLATIONS)
quarantine.write.format("delta").mode("overwrite").save(QUARANTINE)
dq_df.write.format("delta").mode("append").save(DQ_RESULTS)

# ---------- 6. Evidence ----------
silver = spark.read.format("delta").load(SILVER)
viol = spark.read.format("delta").load(VIOLATIONS)
quar = spark.read.format("delta").load(QUARANTINE)
print(f"Bronze rows               : {n_bronze}")
print(f"Duplicate inspection_id   : {n_dup_id}")
print(f"Duplicate records (key)   : {n_dup_rec}")
print(f"Quarantined rows          : {quar.count()}")
print(f"Silver rows               : {silver.count()}")
print(f"Violation rows            : {viol.count()}")

dq_all = spark.read.format("delta").load(DQ_RESULTS)
latest = dq_all.agg(F.max("run_ts")).first()[0]
print(f"\nData quality results (latest run; {dq_all.select('run_ts').distinct().count()} runs stored):")
(dq_all.filter(F.col("run_ts") == latest).orderBy("rule")
     .select("rule", "failed_rows", "checked_rows", "failed_pct").show(truncate=False))

print("Quarantined rows by reason:")
(quar.select(F.explode("dq_reasons").alias("reason")).groupBy("reason").count()
     .orderBy(F.desc("count")).show(truncate=False))
quar.select("inspection_id", "dba_name", "inspection_date", "license_no",
            "risk_level", "dq_reasons").show(5, truncate=False)

print("Silver schema:")
silver.printSchema()
silver.groupBy("risk_level", "risk_label").count().orderBy("risk_level").show()

print("Parsed violations (sample):")
viol.select("inspection_id", "violation_pos", "violation_number",
            F.substring("violation_desc", 1, 60).alias("violation_desc"),
            F.substring("violation_comment", 1, 50).alias("comment")).show(5, truncate=False)

spark.stop()
