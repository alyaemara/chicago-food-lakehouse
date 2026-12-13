from pyspark.sql import functions as F
from common import get_spark, HDFS

spark = get_spark("06_gold")

silver = spark.read.format("delta").load(f"{HDFS}/delta/silver_inspections")
viol = spark.read.format("delta").load(f"{HDFS}/delta/silver_violations")
GOLD = f"{HDFS}/delta/gold"
CODE_CHANGE = "2018-07-01"   # Chicago food code revision: violation numbers changed

def save(df, name):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(f"{GOLD}/{name}"))
    return spark.read.format("delta").load(f"{GOLD}/{name}")

# Only real inspection outcomes are used for outcome statistics
insp = silver.filter("is_inspection_outcome")

def rate(value):
    return F.round(100 * F.avg((F.col("results") == value).cast("int")), 2)

OUTCOME_AGGS = [
    F.count("*").alias("inspections"),
    rate("Pass").alias("pass_rate_pct"),
    rate("Pass w/ Conditions").alias("conditional_pass_pct"),
    rate("Fail").alias("fail_rate_pct"),
    F.round(F.avg("violation_count"), 2).alias("avg_violations"),
]

# ---------- KPIs ----------
overall = insp.agg(*OUTCOME_AGGS).first()
reinsp = insp.filter(F.lower("inspection_type").contains("re-insp"))
reinsp_success = reinsp.agg(
    F.round(100 * F.avg(F.col("results").isin("Pass", "Pass w/ Conditions").cast("int")), 2)).first()[0]
fails_per_licence = (insp.filter(F.col("results") == "Fail")
                     .groupBy("license_no").count())
repeat_fail = fails_per_licence.agg(
    F.round(100 * F.avg((F.col("count") >= 2).cast("int")), 2)).first()[0]

kpis = spark.createDataFrame([
    ("pass_rate_pct", float(overall["pass_rate_pct"]), "Pass / all inspection outcomes"),
    ("conditional_pass_pct", float(overall["conditional_pass_pct"]), "Pass w/ Conditions / all outcomes"),
    ("fail_rate_pct", float(overall["fail_rate_pct"]), "Fail / all outcomes"),
    ("avg_violations_per_inspection", float(overall["avg_violations"]), "Mean number of violations per inspection"),
    ("reinspection_success_pct", float(reinsp_success), "Re-inspections ending in Pass or Pass w/ Conditions"),
    ("repeat_fail_licence_pct", float(repeat_fail), "Licences with 2+ fails / licences with at least 1 fail"),
], "kpi string, value double, definition string")

# ---------- Outcome analyses (time, risk, facility type, location) ----------
by_year = insp.groupBy("inspection_year").agg(*OUTCOME_AGGS).orderBy("inspection_year")
by_month = (insp.withColumn("month", F.month("inspection_date"))
                .groupBy("month").agg(*OUTCOME_AGGS).orderBy("month"))
by_risk = insp.groupBy("risk_level", "risk_label").agg(*OUTCOME_AGGS).orderBy("risk_level")
by_facility = (insp.groupBy("facility_type").agg(*OUTCOME_AGGS)
                   .filter("inspections >= 2000").orderBy(F.desc("fail_rate_pct")))
by_zip = (insp.filter(F.col("zip").isNotNull())
              .groupBy("zip").agg(*OUTCOME_AGGS)
              .filter("inspections >= 1000").orderBy(F.desc("fail_rate_pct")))

# ---------- Violations (current food code only) ----------
v_now = (viol.filter(F.col("inspection_date") >= F.lit(CODE_CHANGE).cast("date"))
             .filter(F.col("results").isin("Pass", "Fail", "Pass w/ Conditions")))
top_violations = (v_now.groupBy("violation_number")
                  .agg(F.first("violation_desc").alias("violation_desc"),
                       F.count("*").alias("occurrences"),
                       F.countDistinct("inspection_id").alias("inspections_cited"))
                  .orderBy(F.desc("occurrences")))

base_fail = (insp.filter(F.col("inspection_date") >= F.lit(CODE_CHANGE).cast("date"))
                 .agg(F.avg((F.col("results") == "Fail").cast("int"))).first()[0])
violation_fail_link = (v_now.dropDuplicates(["inspection_id", "violation_number"])
    .groupBy("violation_number")
    .agg(F.first("violation_desc").alias("violation_desc"),
         F.count("*").alias("inspections_cited"),
         F.round(100 * F.avg((F.col("results") == "Fail").cast("int")), 1).alias("fail_rate_when_cited_pct"))
    .withColumn("lift_vs_baseline", F.round(F.col("fail_rate_when_cited_pct") / (100 * base_fail), 2))
    .filter("inspections_cited >= 500")
    .orderBy(F.desc("fail_rate_when_cited_pct")))

# ---------- Write Gold Delta tables and show results ----------
tables = {
    "gold_kpis": kpis,
    "gold_outcomes_by_year": by_year,
    "gold_outcomes_by_month": by_month,
    "gold_outcomes_by_risk": by_risk,
    "gold_outcomes_by_facility": by_facility,
    "gold_outcomes_by_zip": by_zip,
    "gold_top_violations": top_violations,
    "gold_violation_fail_link": violation_fail_link,
}
for name, df in tables.items():
    save(df, name).createOrReplaceTempView(name)
    print(f"[gold] {name} written")

print(f"\nBaseline fail rate since {CODE_CHANGE}: {100 * base_fail:.1f}%")
print("\nKPIs:")
spark.sql("SELECT kpi, value, definition FROM gold_kpis").show(truncate=False)
print("Outcomes by year:")
spark.sql("SELECT * FROM gold_outcomes_by_year ORDER BY inspection_year").show(20)
print("Outcomes by month:")
spark.sql("SELECT * FROM gold_outcomes_by_month ORDER BY month").show(12)
print("Outcomes by risk:")
spark.sql("SELECT * FROM gold_outcomes_by_risk ORDER BY risk_level").show()
print("Facility types (>= 2000 inspections) by fail rate:")
spark.sql("SELECT * FROM gold_outcomes_by_facility ORDER BY fail_rate_pct DESC").show(10, truncate=False)
print("ZIP codes (>= 1000 inspections) by fail rate:")
spark.sql("SELECT * FROM gold_outcomes_by_zip ORDER BY fail_rate_pct DESC").show(10)
print("Most common violations (since 2018-07-01):")
spark.sql("""SELECT violation_number, substring(violation_desc, 1, 60) AS violation_desc,
                    occurrences, inspections_cited
             FROM gold_top_violations ORDER BY occurrences DESC""").show(10, truncate=False)
print("Violations most linked to failure (since 2018-07-01, >= 500 inspections):")
spark.sql("""SELECT violation_number, substring(violation_desc, 1, 60) AS violation_desc,
                    inspections_cited, fail_rate_when_cited_pct, lift_vs_baseline
             FROM gold_violation_fail_link ORDER BY fail_rate_when_cited_pct DESC""").show(10, truncate=False)

spark.stop()
