import os
import findspark
findspark.init()

from pyspark.sql import SparkSession
from sedona.spark import *

# S3 creds for the object store. On bd we REUSE the platform RustFS (access key
# 'rustfsadmin'); its secret is not the shared Doris password, so read it from the
# environment (export S3_SECRET=...) rather than hardcoding. Endpoint stays the
# stackie1 alias (-> bd-2, path-style).
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "rustfsadmin")
S3_SECRET = os.environ.get("S3_SECRET", "")

SPARK_JARS_PACKAGES = ",".join([
    # SEDONA
    "org.apache.sedona:sedona-spark-3.5_2.12:1.9.0",
    "org.datasyslab:geotools-wrapper:1.9.0-33.5",

    # DORIS
    "org.apache.doris:spark-doris-connector-spark-3.5:26.0.0",

    # MISC
    "com.mysql:mysql-connector-j:9.7.0",
    # "org.postgresql:postgresql:42.7.11",

    # S3
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",

    # LAKEHOUSE (Iceberg only; Delta/Hudi dropped — not Flink-compatible on RustFS).
    # Staged on the cluster by cluster/stage_lakehouse.sh; listed here for bare
    # get_spark()/notebook runs.
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.11.0",
    "org.apache.iceberg:iceberg-aws-bundle:1.11.0",
])

def get_spark(app_name: str = "default"):
    import sys
    spark = (
        SparkSession
        .builder
        .appName(app_name)
        # .config("spark.jars.packages", SPARK_JARS_PACKAGES)

        # All nodes share venv at same path — use sys.executable for both
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)

        # DORIS
        .config("spark.sql.catalog.doris", "org.apache.doris.spark.catalog.DorisTableCatalog")
        .config("spark.sql.catalog.doris.doris.fenodes", "stackie1:8030")
        .config("spark.sql.catalog.doris.doris.query.port", "9030")
        .config("spark.sql.catalog.doris.doris.user", "root")
        .config("spark.sql.catalog.doris.doris.password", "Stackie@DATN253")

        # RUSTFS S3
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # use path-style access - you can change this, see: https://stackoverflow.com/a/59732437
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        
        # credentials from Rustfs (platform RustFS on bd; secret via env S3_SECRET)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
        
        # endpoint configuration (you can enable ssl, but more work)
        .config("spark.hadoop.fs.s3a.endpoint", "stackie1:9000")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    return spark

def get_sedona():
    spark = get_spark()
    sedona = SedonaContext.create(spark)
    return sedona