import time
import statistics
from pyspark.sql import functions as F
from common import get_spark, read_raw, HDFS

spark = get_spark("03_query_comparison")

# Same logical table from four physical sources
sources = {
    "csv":            read_raw(spark).drop("_corrupt_record")
                                     .withColumn("inspection_year", F.year("inspection_date")),
    "parquet_snappy": spark.read.parquet(f"{HDFS}/parquet/inspections_snappy"),
    "parquet_gzip":   spark.read.parquet(f"{HDFS}/parquet/inspections_gzip"),
    "parquet_zstd":   spark.read.parquet(f"{HDFS}/parquet/inspections_zstd"),
}

# Q1: outcome distribution for one year (filter on the partition column)
def q1(df):
    return (df.filter(F.col("inspection_year") == 2024)
              .groupBy("results").count()
              .orderBy(F.desc("count")))

# Q2: fail rate by risk level (all years, 2 of 18 columns)
def q2(df):
    return (df.groupBy("risk")
              .agg(F.count("*").alias("inspections"),
                   F.round(100 * F.avg((F.col("results") == "Fail").cast("int")), 1)
                    .alias("fail_rate_pct"))
              .orderBy("risk"))

# Q3: top 10 facility types by failed inspections since 2022
def q3(df):
    return (df.filter((F.col("inspection_year") >= 2022) & (F.col("results") == "Fail"))
              .groupBy("facility_type").count()
              .orderBy(F.desc("count"), "facility_type")
              .limit(10))

queries = {"Q1": q1, "Q2": q2, "Q3": q3}

# 1) The queries return identical results on CSV and Parquet
for name, q in queries.items():
    same = set(q(sources["csv"]).collect()) == set(q(sources["parquet_snappy"]).collect())
    print(f"[check] {name} CSV result == Parquet result: {same}")
    q(sources["parquet_snappy"]).show(truncate=False)

# 2) Timing: 1 warm-up run, then median of 3 timed runs
def median_time(build, runs=3):
    build().collect()
    times = []
    for _ in range(runs):
        t0 = time.time()
        build().collect()
        times.append(time.time() - t0)
    return statistics.median(times)

timing = {}
for name, q in queries.items():
    for src, df in sources.items():
        timing[(name, src)] = median_time(lambda: q(df))

print("\n[time] median of 3 runs (seconds), after 1 warm-up run")
print(f"{'query':6s}" + "".join(f"{s:>16s}" for s in sources))
for name in queries:
    print(f"{name:6s}" + "".join(f"{timing[(name, s)]:16.2f}" for s in sources))
print("\n[speed-up] CSV time / Parquet-snappy time")
for name in queries:
    print(f"{name}: {timing[(name, 'csv')] / timing[(name, 'parquet_snappy')]:.1f}x")

# 3) Physical plans for Q1
print("\n========== Q1 plan on CSV ==========")
q1(sources["csv"]).explain("formatted")
print("\n========== Q1 plan on Parquet (snappy) ==========")
q1(sources["parquet_snappy"]).explain("formatted")

spark.stop()
