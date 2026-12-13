from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, HDFS

spark = get_spark("07_delta_operations")

SILVER = f"{HDFS}/delta/silver_inspections"
DEMO = f"{HDFS}/delta/ops_demo_inspections"

# Start from an empty location so the script can be rerun
conf = spark._jsc.hadoopConfiguration()
Path = spark._jvm.org.apache.hadoop.fs.Path
p = Path(DEMO)
fs = p.getFileSystem(conf)
if fs.exists(p):
    fs.delete(p, True)

s2026 = spark.read.format("delta").load(SILVER).filter("inspection_year = 2026")

def between(start, end):
    return s2026.filter(F.col("inspection_date").between(start, end))

def rows(version=None):
    reader = spark.read.format("delta")
    if version is not None:
        reader = reader.option("versionAsOf", version)
    return reader.load(DEMO)

# v0: CREATE
s2026.filter(F.col("inspection_date") < "2026-12-01").write.format("delta").save(DEMO)
print(f"[v0 CREATE] rows: {rows().count()}")

# v1, v2: CHECK constraints
spark.sql(f"""ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_results CHECK (results IN
  ('Pass','Fail','Pass w/ Conditions','Out of Business','No Entry','Not Ready','Business Not Located'))""")
spark.sql(f"ALTER TABLE delta.`{DEMO}` ADD CONSTRAINT valid_risk_level CHECK (risk_level BETWEEN 1 AND 3)")
print("\n[constraints] defined on the table:")
(spark.sql(f"SHOW TBLPROPERTIES delta.`{DEMO}`")
      .filter(F.col("key").startswith("delta.constraints")).show(truncate=False))

bad_row = rows().limit(1).withColumn("results", F.lit("Unknown"))
spark.sparkContext.setLogLevel("OFF")   # this failure is expected: hide its stack trace
try:
    bad_row.write.format("delta").mode("append").save(DEMO)
    print("[constraint] ERROR: invalid row was accepted")
except Exception as e:
    msg = str(e)
    start = msg.find("[DELTA_VIOLATE_CONSTRAINT")
    reason = msg[start:start + 300] if start >= 0 else msg.splitlines()[0]
    print("[constraint] invalid row rejected ->", " ".join(reason.split()))
finally:
    spark.sparkContext.setLogLevel("WARN")
print(f"[constraint] rows after rejected write: {rows().count()} (unchanged)")

# v3: APPEND
between("2026-12-01", "2026-12-04").write.format("delta").mode("append").save(DEMO)
print(f"\n[v3 APPEND] rows: {rows().count()}")

# v4: APPEND with schema evolution (new column inspection_month)
print(f"[v4] columns before: {len(rows().columns)}")
(between("2026-12-05", "2026-12-07")
    .withColumn("inspection_month", F.date_format("inspection_date", "yyyy-MM"))
    .write.format("delta").mode("append").option("mergeSchema", "true").save(DEMO))
v4 = rows()
print(f"[v4 SCHEMA EVOLUTION] columns after: {len(v4.columns)}, rows: {v4.count()}")
(v4.groupBy(F.col("inspection_month").isNull().alias("inspection_month_is_null"))
   .count().show())

# v5: MERGE (upsert) 6-11 Dec: 6-7 Dec match existing rows, 8-11 Dec are new
source = (between("2026-12-06", "2026-12-11")
          .withColumn("inspection_month", F.date_format("inspection_date", "yyyy-MM")))
print(f"[v5] MERGE source rows: {source.count()}")
(DeltaTable.forPath(spark, DEMO).alias("t")
    .merge(source.alias("s"), "t.inspection_id = s.inspection_id")
    .whenMatchedUpdateAll()
    .whenNotMatchedInsertAll()
    .execute())
v5 = rows()
print(f"[v5 MERGE] rows: {v5.count()}, distinct inspection_id: "
      f"{v5.select('inspection_id').distinct().count()}")

# Time travel
print("\n[time travel] row count at each version:")
for v in [0, 3, 4, 5]:
    print(f"  version {v}: {rows(v).count()} rows, {len(rows(v).columns)} columns")
print("  'inspection_month' in version 3 schema:", "inspection_month" in rows(3).columns)
print("  'inspection_month' in version 5 schema:", "inspection_month" in rows(5).columns)

# History
print("\n[history]")
m = F.col("operationMetrics")
(DeltaTable.forPath(spark, DEMO).history()
    .select("version", "operation",
            F.coalesce(F.col("operationParameters")["name"], F.lit("")).alias("constraint"),
            m["numOutputRows"].alias("rows_written"),
            m["numTargetRowsInserted"].alias("merge_inserted"),
            m["numTargetRowsUpdated"].alias("merge_updated"))
    .orderBy("version").show(truncate=False))

spark.stop()
