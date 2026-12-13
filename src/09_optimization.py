import io, os, time, statistics, contextlib
from pyspark.sql import functions as F
from common import get_spark, HDFS

spark = get_spark("09_optimization")
PLANS = "/opt/project/outputs/plans"
os.makedirs(PLANS, exist_ok=True)
silver = spark.read.format("delta").load(f"{HDFS}/delta/silver_inspections")
viol = spark.read.format("delta").load(f"{HDFS}/delta/silver_violations")
summary = []

def median_time(build, runs=3):
    build().collect()                      # warm-up
    times = []
    for _ in range(runs):
        t0 = time.time(); build().collect(); times.append(time.time() - t0)
    return statistics.median(times)

KEYS = ("Scan", "PartitionFilters", "SortMergeJoin", "BroadcastHashJoin",
        "BroadcastExchange", "InMemoryTableScan", "InMemoryRelation")

def show_plan(df, name):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain("formatted")
    text = buf.getvalue()
    with open(f"{PLANS}/{name}.txt", "w") as f:
        f.write(text)
    lines = [l.strip() for l in text.splitlines() if any(k in l for k in KEYS) and "+-" not in l]
    print(f"  plan [{name}]  (full plan: outputs/plans/{name}.txt)")
    for l in dict.fromkeys(lines):
        print("     ", l[:150])

print("=== Optimization 1: partition pruning ===")
UNPART = f"{HDFS}/delta/silver_unpartitioned"
silver.repartition(8).write.format("delta").mode("overwrite").save(UNPART)
unpart = spark.read.format("delta").load(UNPART)

def q_year(df):
    return df.filter(F.col("inspection_year") == 2024).groupBy("results").count()

t_before = median_time(lambda: q_year(unpart))
t_after = median_time(lambda: q_year(silver))
print(f"  unpartitioned: {t_before:.2f} s | partitioned by year: {t_after:.2f} s")
show_plan(q_year(unpart), "opt1_before_unpartitioned")
show_plan(q_year(silver), "opt1_after_partition_pruning")
summary.append(("partition pruning", t_before, t_after))

print("\n=== Optimization 2: caching an expensive, reused DataFrame ===")
# Splitting and regex-parsing the violations text is CPU-heavy; 3 queries reuse the result
parsed = (silver.filter(F.col("inspection_date") >= F.lit("2018-07-01").cast("date"))
    .select("inspection_id", "facility_type", "results",
            F.explode(F.split("violations", r"\s+\|\s+")).alias("v"))
    .withColumn("violation_number", F.regexp_extract("v", r"^\s*(\d+)\.", 1).cast("int"))
    .withColumn("comment_len", F.length(F.regexp_extract("v", r"- Comments:\s*(.*)$", 1)))
    .drop("v"))

def workload(df):
    df.groupBy("violation_number").count().collect()
    df.groupBy("facility_type").agg(F.avg("comment_len")).collect()
    df.filter(F.col("results") == "Fail").groupBy("violation_number").count().collect()

def time_workload(df, runs=3):
    times = []
    for _ in range(runs):
        t0 = time.time(); workload(df); times.append(time.time() - t0)
    return statistics.median(times)

workload(parsed)                                   # warm-up
t_before = time_workload(parsed)
show_plan(parsed.groupBy("violation_number").count(), "opt2_before_no_cache")
parsed.cache()
t0 = time.time(); n = parsed.count(); t_fill = time.time() - t0
t_after = time_workload(parsed)
print(f"  rows reused: {n} | cache fill (first action): {t_fill:.2f} s")
print(f"  3-query workload without cache: {t_before:.2f} s | with cache: {t_after:.2f} s")
show_plan(parsed.groupBy("violation_number").count(), "opt2_after_cache")
parsed.unpersist()
summary.append(("caching", t_before, t_after))

import json, urllib.request
print("\n=== Optimization 3: broadcast join ===")
lookup = (spark.read.format("delta").load(f"{HDFS}/delta/gold/gold_top_violations")
          .select("violation_number", F.col("violation_desc").alias("code_desc")))
v_now = (viol.filter(F.col("inspection_date") >= F.lit("2018-07-01").cast("date"))
             .select("violation_number", "violation_comment"))
print(f"  large side rows: {v_now.count()} | small side rows: {lookup.count()}")

def q_join(small):
    return (v_now.join(small, "violation_number")
            .groupBy("code_desc")
            .agg(F.count("*").alias("n"), F.avg(F.length("violation_comment")).alias("avg_comment_len")))

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
sc = spark.sparkContext

def timed_run(build, group):
    sc.setJobGroup(group, group)
    t0 = time.time(); build().collect()
    return time.time() - t0

timed_run(lambda: q_join(lookup), "warmup")
timed_run(lambda: q_join(F.broadcast(lookup)), "warmup")
smj, bhj = [], []
for _ in range(3):   # alternate the two variants to remove run-order bias
    smj.append(timed_run(lambda: q_join(lookup), "smj"))
    bhj.append(timed_run(lambda: q_join(F.broadcast(lookup)), "bhj"))
t_before, t_after = statistics.median(smj), statistics.median(bhj)

def shuffle_mb_per_run(group, runs=3):
    base = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    jobs = json.load(urllib.request.urlopen(f"{base}/jobs"))
    stage_ids = {s for j in jobs if j.get("jobGroup") == group for s in j["stageIds"]}
    stages = json.load(urllib.request.urlopen(f"{base}/stages"))
    written = sum(s.get("shuffleWriteBytes", 0) for s in stages if s["stageId"] in stage_ids)
    return written / runs / (1024 * 1024)

print(f"  sort-merge join: {t_before:.2f} s | broadcast join: {t_after:.2f} s  (median, alternating runs)")
print(f"  shuffle written per run: sort-merge {shuffle_mb_per_run('smj'):.2f} MB | "
      f"broadcast {shuffle_mb_per_run('bhj'):.2f} MB")
show_plan(q_join(lookup), "opt3_before_sortmergejoin")
show_plan(q_join(F.broadcast(lookup)), "opt3_after_broadcast")
summary.append(("broadcast join", t_before, t_after))

print("\n=== Summary (median of 3 runs after warm-up) ===")
for name, before, after in summary:
    print(f"  {name:18s} before {before:6.2f} s | after {after:6.2f} s | speed-up {before / after:4.1f}x")

spark.stop()
