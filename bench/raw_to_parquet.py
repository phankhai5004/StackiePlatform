"""One-off: read a gps_raw slice from Doris via the spark-doris-connector and write it to
Parquet on RustFS, so the SAME raw rows can be loaded into a fresh Iceberg table (and a fresh
Doris table) for a fair raw-data storage-footprint comparison.
  spark-submit bench/raw_to_parquet.py --filter "event_date='2025-06-20'" --out s3a://stackie-thesis/shared/raw_day
"""
import argparse, sys
from pyspark.sql import SparkSession


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--filter", required=True, help="doris.filter.query, e.g. event_date='2025-06-20'")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    s = SparkSession.builder.appName("raw_to_parquet").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    df = (s.read.format("doris")
          .option("doris.table.identifier", "stackie.gps_raw")
          .option("doris.fenodes", "stackie1:8030")
          .option("user", "root").option("password", "Stackie@DATN253")
          .option("doris.filter.query", args.filter)
          .load())
    n = df.count()
    df.write.mode("overwrite").parquet(args.out)
    print(f"RAW_PARQUET_DONE rows={n} -> {args.out}", flush=True)
    s.stop()


if __name__ == "__main__":
    main()
