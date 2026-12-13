from pyspark.sql import functions as F
from delta.tables import DeltaTable
from common import get_spark, HDFS

spark = get_spark("08_incremental")

SILVER = f"{HDFS}/delta/silver_inspections"
TARGET = f"{HDFS}/delta/incremental_inspections"
BATCH_LOG = f"{HDFS}/delta/incremental_batch_log"
BATCHES = {
    1: ("2010-01-01", "2018-12-31"),
    2: ("2019-01-01", "2022-12-31"),
    3: ("2023-01-01", "2026-12-31"),
}

# Start clean so the whole experiment is reproducible
conf = spark._jsc.hadoopConfiguration()
Path = spark._jvm.org.apache.hadoop.fs.Path
for loc in [TARGET, BATCH_LOG]:
    p = Path(loc)
    fs = p.getFileSystem(conf)
    if fs.exists(p):
        fs.delete(p, True)

silver = spark.read.format("delta").load(SILVER)
HASH_COLS = [c for c in silver.columns if not c.startswith("_")]

def load_batch(batch_id):
    start, end = BATCHES[batch_id]
    return (silver
            .filter(F.col("inspection_date").between(start, end))
            .withColumn("row_hash", F.sha2(F.concat_ws("||", *[
                F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in HASH_COLS]), 256)))

def merge_changes(src):
    # keep only rows that are new or whose values changed
    current = spark.read.format("delta").load(TARGET).select("inspection_id", "row_hash")
    changes = src.join(current, ["inspection_id", "row_hash"], "left_anti")
    changed = changes.count()
    if changed == 0:
        return "skipped", changed, 0, 0
    (DeltaTable.forPath(spark, TARGET).alias("t")
        .merge(changes.alias("s"), "t.inspection_id = s.inspection_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute())
    metrics = DeltaTable.forPath(spark, TARGET).history(1).select("operationMetrics").first()[0]
    return ("merge", changed, int(metrics.get("numTargetRowsInserted", 0)),
            int(metrics.get("numTargetRowsUpdated", 0)))

def process(batch_id, label):
    start, end = BATCHES[batch_id]
    src = load_batch(batch_id)
    rows_in = src.count()
    if not DeltaTable.isDeltaTable(spark, TARGET):
        src.write.format("delta").partitionBy("inspection_year").save(TARGET)
        mode, changed, inserted, updated = "initial_load", rows_in, rows_in, 0
    else:
        mode, changed, inserted, updated = merge_changes(src)
    target = spark.read.format("delta").load(TARGET)
    total, ids = target.count(), target.select("inspection_id").distinct().count()
    print(f"[{label:5s}] batch {batch_id} {start}..{end} | mode={mode:12s} | read={rows_in:6d} "
          f"new_or_changed={changed:6d} inserted={inserted:6d} updated={updated:6d} | "
          f"table rows={total} distinct ids={ids}")
    row = [(batch_id, label, start, end, mode, rows_in, changed, inserted, updated, total)]
    schema = ("batch_id int, run string, start_date string, end_date string, mode string, "
              "rows_read long, new_or_changed long, inserted long, updated long, table_rows long")
    (spark.createDataFrame(row, schema).withColumn("run_ts", F.current_timestamp())
          .write.format("delta").mode("append").save(BATCH_LOG))

process(1, "run")
process(2, "run")
process(3, "run")
process(3, "rerun")
process(1, "rerun")

final = spark.read.format("delta").load(TARGET)
n_silver, n_final = silver.count(), final.count()
dups = n_final - final.select("inspection_id").distinct().count()
print(f"\nSilver rows: {n_silver} | incremental table rows: {n_final} | "
      f"equal: {n_final == n_silver} | duplicate ids: {dups}")

print("\nBatch log:")
(spark.read.format("delta").load(BATCH_LOG).orderBy("run_ts")
     .drop("run_ts").show(truncate=False))

print("Incremental table history:")
m = F.col("operationMetrics")
(DeltaTable.forPath(spark, TARGET).history().orderBy("version")
    .select("version", "operation",
            m["numOutputRows"].alias("rows_written"),
            m["numTargetRowsInserted"].alias("inserted"),
            m["numTargetRowsUpdated"].alias("updated"))
    .show(truncate=False))

spark.stop()
