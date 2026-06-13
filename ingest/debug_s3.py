import findspark
findspark.init()

import boto3
import duckdb
from pyspark.sql import SparkSession

SPARK_JARS = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])

s3 = boto3.client(
    "s3",
    endpoint_url="http://stackie1:9000",
    aws_access_key_id="stackie",
    aws_secret_access_key="Stackie@DATN253",
)

paginator = s3.get_paginator("list_objects_v2")
all_keys = [
    obj["Key"]
    for page in paginator.paginate(Bucket="stackie", Prefix="output/")
    for obj in page.get("Contents", [])
    if not obj["Key"].endswith("/") and obj["Size"] > 0
]
print(f"[boto3] total files: {len(all_keys)}\n")


def duckdb_con():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("""
        SET s3_endpoint='stackie1:9000';
        SET s3_access_key_id='stackie';
        SET s3_secret_access_key='Stackie@DATN253';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con


# ── Test A: DuckDB reads a single file — ground-truth schema + row count ──────
print("=== Test A: DuckDB single file (schema + row count) ===")
con = duckdb_con()
rel = con.sql("SELECT * FROM read_parquet('s3://stackie/output/part_00000.parquet') LIMIT 0")
print(f"  Schema: {rel.dtypes}")
count = con.sql("SELECT COUNT(*) FROM read_parquet('s3://stackie/output/part_00000.parquet')").fetchone()[0]
print(f"  Rows  : {count:,}\n")


# ── Test B: PyArrow reads a file on executor, yielded into Spark ──────────────
print("=== Test B: PyArrow mapPartitions → Spark DataFrame (10 files) ===")
spark = (
    SparkSession.builder.appName("debug_s3")
    .config("spark.jars.packages", SPARK_JARS)
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.access.key", "stackie")
    .config("spark.hadoop.fs.s3a.secret.key", "Stackie@DATN253")
    .config("spark.hadoop.fs.s3a.endpoint", "stackie1:9000")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.sql.execution.arrow.pyspark.enabled", "true")
    .getOrCreate()
)

def read_via_pyarrow(keys):
    import pyarrow.parquet as pq
    import pyarrow.fs as pafs

    s3fs = pafs.S3FileSystem(
        endpoint_override="stackie1:9000",
        access_key="stackie",
        secret_key="Stackie@DATN253",
        scheme="http",
    )
    for key in keys:
        table = pq.read_table(f"stackie/{key}", filesystem=s3fs)
        df = table.to_pandas()
        for row in df.itertuples(index=False):
            yield tuple(row)

SAMPLE = all_keys[:10]
cols = con.sql("SELECT * FROM read_parquet('s3://stackie/output/part_00000.parquet') LIMIT 0").columns

try:
    rdd = spark.sparkContext.parallelize(SAMPLE, numSlices=len(SAMPLE))
    rows_rdd = rdd.mapPartitions(read_via_pyarrow)
    df = spark.createDataFrame(rows_rdd, schema=cols)
    print(f"  Rows in 10 files : {df.count():,}  (expected {10 * 500_000:,})")
except Exception as e:
    print(f"  FAILED: {e}")
print()


# ── Test C: same approach, all 2021 files ─────────────────────────────────────
print("=== Test C: PyArrow mapPartitions → Spark DataFrame (all 2021 files) ===")
try:
    rdd_all = spark.sparkContext.parallelize(all_keys, numSlices=200)
    rows_rdd_all = rdd_all.mapPartitions(read_via_pyarrow)
    df_all = spark.createDataFrame(rows_rdd_all, schema=cols)
    print(f"  Total rows: {df_all.count():,}  (expected 1,010,494,425)")
except Exception as e:
    print(f"  FAILED: {e}")

spark.stop()
