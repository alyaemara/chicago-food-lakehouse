from pyspark.sql import SparkSession
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, DoubleType, DateType)

HDFS = "hdfs://namenode:9000/food"
RAW_CSV = f"{HDFS}/raw/food_inspections.csv"

# Explicit schema: column names in snake_case (Parquet/Delta do not allow
# spaces or '#'), types chosen from the dataset documentation.
RAW_SCHEMA = StructType([
    StructField("inspection_id",   IntegerType(), True),
    StructField("dba_name",        StringType(),  True),
    StructField("aka_name",        StringType(),  True),
    StructField("license_no",      IntegerType(), True),
    StructField("facility_type",   StringType(),  True),
    StructField("risk",            StringType(),  True),
    StructField("address",         StringType(),  True),
    StructField("city",            StringType(),  True),
    StructField("state",           StringType(),  True),
    StructField("zip",             StringType(),  True),
    StructField("inspection_date", DateType(),    True),
    StructField("inspection_type", StringType(),  True),
    StructField("results",         StringType(),  True),
    StructField("violations",      StringType(),  True),
    StructField("latitude",        DoubleType(),  True),
    StructField("longitude",       DoubleType(),  True),
    StructField("location",        StringType(),  True),
    StructField("_corrupt_record", StringType(),  True),
])


def get_spark(app_name):
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_raw(spark, multiline=False):
    return (spark.read.format("csv")
            .option("header", True)
            .option("dateFormat", "MM/dd/yyyy")
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .option("multiLine", multiline)
            .option("escape", '"')
            .schema(RAW_SCHEMA)
            .load(RAW_CSV))
