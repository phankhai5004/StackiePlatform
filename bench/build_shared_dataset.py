#!/usr/bin/env python3
"""
Build ONE identical aggregated dataset and load it into both stores, so the static axes
(3 footprint, 2 query, 4b schema) compare Doris vs Iceberg on the SAME rows -- any
difference is the store, not the data.

Stages (run under spark-submit; iceberg catalog + doris-connector jar come from
/opt/spark/conf + /opt/spark/jars):

  --stage agg
      Read data/<slice> (default medium), aggregate to H3 res-8 cells ONCE (same shape as
      engines/spark/lakehouse_sink.py: cnt / n_vehicles / avg_speed / emit_t / window_end),
      and write the canonical aggregate to a Parquet dir (--agg-path). Run once.

  --stage doris   --table <t> [--codec zstd]
      Read the canonical Parquet and write it to a FRESH Doris table via the
      spark-doris-connector (mode append; table pre-created by --create-doris or the driver).

  --stage iceberg --table <t> --engine {spark,flink} [--codec zstd]
      Read the canonical Parquet and write it to a FRESH Iceberg table with the given
      Parquet codec (createOrReplace).

The two loads read the identical Parquet, so COUNT(*) and the rows match exactly.

  spark-submit bench/build_shared_dataset.py --stage agg   --agg-path /tmp/shared_agg
  spark-submit bench/build_shared_dataset.py --stage iceberg --table shared_ice_spark --engine spark --codec zstd
  spark-submit bench/build_shared_dataset.py --stage doris   --table shared_doris
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import (DORIS_FE, DORIS_HTTP_PORT, DORIS_MYSQL_PORT,
                            DORIS_USER, DORIS_PASS)

H3_RES = 8


def build_spark(app):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.pyspark.python", sys.executable)
            .getOrCreate())


# ── stage agg: medium slice -> H3-cell aggregate -> canonical Parquet ────────────

def stage_agg(spark, slice_name, agg_path, window_s=0):
    # data/<slice>/*.csv is local to the driver node ONLY, so a distributed spark.read
    # fails on remote executors (SparkFileNotFoundError). Read + aggregate on the DRIVER
    # with pandas + h3, then ship the aggregate to Spark and write canonical Parquet (RustFS).
    #
    # window_s=0 -> group by cell only (one snapshot, ~1.2k cells; tiny).
    # window_s>0 -> group by (cell, event-time window of W seconds), the real sink-output
    #   shape (cell x window) -> ~1e5+ rows, a realistic scale where doris's fixed per-tablet
    #   overhead amortizes (the whole point of the fair footprint re-measure).
    import glob
    import pandas as pd
    import h3 as _h3
    from pyspark.sql import functions as F

    cellfn = _h3.latlng_to_cell if hasattr(_h3, "latlng_to_cell") else _h3.geo_to_h3
    files = sorted(glob.glob(f"data/{slice_name}/*.csv"))
    pdf = pd.concat([pd.read_csv(f, usecols=["vehicle", "datetime", "speed", "x", "y"])
                     for f in files], ignore_index=True)
    pdf = pdf[pdf.vehicle.notna()
              & pdf.x.between(106.30, 107.05) & pdf.y.between(10.35, 11.20)].copy()
    # window_s < 0 -> RAW passthrough (no aggregation): the raw telemetry rows themselves,
    # to test footprint on high-entropy raw data (vs the super-compressible aggregated cells).
    if window_s and window_s < 0:
        sdf = (spark.createDataFrame(pdf.rename(columns={"datetime": "event_t"}))
               .selectExpr("vehicle", "cast(event_t as bigint) event_t",
                           "cast(speed as double) speed",
                           "cast(x as double) x", "cast(y as double) y"))
        sdf.write.mode("overwrite").parquet(agg_path)
        print(f"[shared] RAW {slice_name} -> {len(pdf)} rows at {agg_path}", flush=True)
        return
    pdf["cell_id"] = [cellfn(la, lo, H3_RES) for la, lo in zip(pdf.y.values, pdf.x.values)]
    if window_s and window_s > 0:
        pdf["win_end_epoch"] = (pdf.datetime // window_s) * window_s + window_s
        keys = ["cell_id", "win_end_epoch"]
    else:
        keys = ["cell_id"]
    agg = (pdf.groupby(keys)
           .agg(cnt=("vehicle", "size"), n_vehicles=("vehicle", "nunique"),
                avg_speed=("speed", "mean"), max_event_t=("datetime", "max"))
           .reset_index())
    sdf = spark.createDataFrame(agg)
    if window_s and window_s > 0:
        sdf = sdf.withColumn("window_end", F.col("win_end_epoch").cast("timestamp"))
    else:
        sdf = sdf.withColumn("window_end", F.current_timestamp())
    sdf = (sdf.withColumn("cnt", F.col("cnt").cast("bigint"))
           .withColumn("n_vehicles", F.col("n_vehicles").cast("int"))
           .withColumn("emit_t", F.coalesce(F.col("max_event_t").cast("timestamp"),
                                            F.current_timestamp()))
           .select("window_end", "cell_id", "cnt", "n_vehicles", "avg_speed", "emit_t"))
    sdf.write.mode("overwrite").parquet(agg_path)
    print(f"[shared] aggregated {slice_name} (window_s={window_s}) -> {len(agg)} rows "
          f"at {agg_path}", flush=True)


# ── stage subset: whole-vehicle subsample of a raw Parquet (composition control) ──

def stage_subset(spark, src_path, out_path, rows_target):
    # Pick WHOLE vehicles until ~rows_target, keeping each vehicle's full time
    # series. Random row-sampling would thin every vehicle's series and change the
    # sampling density -- the very property the composition experiment isolates.
    # Vehicles are taken in deterministic pseudo-random order (md5 of the id):
    # largest-first would bias the subset toward the densest-sampled vehicles.
    from pyspark.sql import functions as F
    df = spark.read.parquet(src_path)
    counts = (df.groupBy("vehicle").count()
                .orderBy(F.md5(F.col("vehicle").cast("string"))).collect())
    picked, total = [], 0
    for r in counts:
        if total >= rows_target:
            break
        picked.append(r["vehicle"]); total += r["count"]
    sub = df.filter(F.col("vehicle").isin(picked))
    sub.write.mode("overwrite").parquet(out_path)
    print(f"[shared] subset {src_path} -> {out_path}: {total} rows "
          f"({len(picked)} vehicles, target {rows_target})", flush=True)


# ── stage raw_band: composition-controlled raw slice (dense/sparse) -> Parquet ──

# cadence bands by per-vehicle rows/active-day over June (bbox): dense reporters sample at a
# ~10s measured median gap, sparse at ~30s. The gap between the thresholds drops the ambiguous
# middle band so the two compositions are clean. NB: it is the SPARSE band that is the
# idle-heavy, highly compressible one (55% of consecutive rows repeat the previous position,
# vs 33% on dense) -- a rarely-reporting vehicle is mostly parked, a fast-reporting one is
# working a route. Measured in bench/domain_stats.py; see thesis sec:domain-workload.
_DENSE_MIN_RPD, _SPARSE_MAX_RPD = 4500, 3200
_BAND_START, _BAND_END = "2025-06-01", "2025-06-30"
_BAND_BBOX = "x BETWEEN 106.30 AND 107.05 AND y BETWEEN 10.35 AND 11.20"


def _pick_band_vehicles(band, rows_target):
    """Classify vehicles by rows/active-day cadence over June (bbox), then pick WHOLE
    vehicles in the requested band in deterministic md5(id) order until cumulative rows
    >= rows_target. Whole vehicles keep each vehicle's native sampling density -- the
    composition property the size-vs-composition 2x2 isolates (random row-sampling would
    flatten it). Returns (picked_ids, approx_rows)."""
    import hashlib
    import pymysql
    db = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                         password=DORIS_PASS, database="stackie")
    with db.cursor() as c:
        c.execute("SELECT vehicle, count(*) rws, "
                  "count(*)/count(DISTINCT event_date) rpd FROM gps_raw "
                  "WHERE event_date BETWEEN %s AND %s AND " + _BAND_BBOX +
                  " GROUP BY vehicle", (_BAND_START, _BAND_END))
        veh = c.fetchall()
    if band == "dense":
        cand = [(v, int(r)) for (v, r, rpd) in veh if float(rpd) >= _DENSE_MIN_RPD]
    elif band == "sparse":
        cand = [(v, int(r)) for (v, r, rpd) in veh if float(rpd) <= _SPARSE_MAX_RPD]
    else:
        raise ValueError(f"band must be dense|sparse, got {band!r}")
    cand.sort(key=lambda t: hashlib.md5(t[0].encode()).hexdigest())
    picked, total = [], 0
    for v, r in cand:
        if total >= rows_target:
            break
        picked.append(v); total += r
    print(f"[band] {band}: {len(cand)} candidate veh, picked {len(picked)} "
          f"(~{total} rows, target {rows_target})", flush=True)
    return picked, total


def stage_raw_band(spark, band, rows_target, out_path):
    # Build a composition-controlled raw slice and write the canonical 5-col raw parquet
    # (vehicle,event_t,speed,x,y), same shape as stage_agg's window_s<0 output. Doris does
    # the filter/projection in its own MPP scan (fast, indexed) into a tmp table, then Spark
    # connector-reads ONLY that small table -> parquet. (Reading gps_raw directly through the
    # connector over-reads the whole June partition -- the predicate does not prune -- so we
    # let Doris filter first.)
    import pymysql
    picked, _approx = _pick_band_vehicles(band, rows_target)
    inlist = ",".join("'%s'" % v.replace("'", "''") for v in picked)
    tmp = f"tmp_rawband_{band}_{rows_target}"
    dbu = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                          password=DORIS_PASS, database="ufms")
    with dbu.cursor() as c:
        c.execute(f"DROP TABLE IF EXISTS ufms.{tmp}")
        c.execute(
            f"CREATE TABLE ufms.{tmp} PROPERTIES('replication_num'='1') AS "
            f"SELECT vehicle, cast(datetime AS bigint) event_t, "
            f"cast(speed AS double) speed, cast(x AS double) x, cast(y AS double) y "
            f"FROM stackie.gps_raw WHERE vehicle IN ({inlist}) "
            f"AND event_date BETWEEN '{_BAND_START}' AND '{_BAND_END}' AND {_BAND_BBOX}")
        c.execute(f"SELECT count(*) FROM ufms.{tmp}")
        n_tmp = c.fetchone()[0]
    print(f"[band] {band} CTAS ufms.{tmp}: {n_tmp} rows", flush=True)
    try:
        df = (spark.read.format("doris")
              .option("doris.table.identifier", f"ufms.{tmp}")
              .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
              .option("user", DORIS_USER).option("password", DORIS_PASS)
              .load())
        df.write.mode("overwrite").parquet(out_path)
        n = spark.read.parquet(out_path).count()
        print(f"[band] {band} wrote {n} rows -> {out_path}", flush=True)
    finally:
        with dbu.cursor() as c:
            c.execute(f"DROP TABLE IF EXISTS ufms.{tmp}")


# ── stage iceberg: canonical Parquet -> fresh Iceberg table (codec) ─────────────

_ICE_PROPS = ("'write.metadata.delete-after-commit.enabled'='true',"
              "'write.metadata.previous-versions-max'='10',"
              "'commit.manifest-merge.enabled'='true'")


def _with_emit_t(df):
    # streaming raw sinks write (vehicle,event_t,speed,x,y,emit_t); a bulk-loaded table
    # that will later receive streaming appends needs the same 6-col schema. Derive
    # emit_t from event_t (event time as emit time; the uw queries never read it).
    from pyspark.sql import functions as F
    if "emit_t" not in df.columns:
        df = df.withColumn("emit_t", F.to_timestamp(F.col("event_t")))
    return df


def _is_raw(df):
    # raw telemetry shape (vehicle/event_t/...) vs aggregated cells (has cell_id)
    return "event_t" in df.columns and "cell_id" not in df.columns


def _required(df, defaults):
    # DSv2 refuses nullable-schema writes into NOT NULL iceberg cols; coalesce only
    # flips the schema nullability flag (nulls are already filtered upstream).
    from pyspark.sql import functions as F
    types = dict(df.dtypes)
    for c, d in defaults.items():
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(d).cast(types[c])))
    return df


def stage_iceberg(spark, agg_path, table, codec, add_emit_t=False):
    t = table if "." in table else f"iceberg.ufms.{table}"
    df = spark.read.parquet(agg_path)
    if add_emit_t:
        df = _with_emit_t(df)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.ufms")
    if _is_raw(df):
        # DDL-parity convention (2026-07-08): explicit day-partitioned + key-sorted
        # table mirroring the doris DUPLICATE KEY(vehicle,event_t) + AUTO PARTITION DDL.
        from pyspark.sql import functions as F
        emit_col = ", emit_t TIMESTAMP" if "emit_t" in df.columns else ""
        spark.sql(f"""
            CREATE OR REPLACE TABLE {t} (
                vehicle STRING NOT NULL, event_t BIGINT NOT NULL, event_ts TIMESTAMP NOT NULL,
                speed DOUBLE, x DOUBLE, y DOUBLE{emit_col}
            ) USING iceberg
            PARTITIONED BY (days(event_ts))
            TBLPROPERTIES ({_ICE_PROPS},'write.parquet.compression-codec'='{codec}')""")
        spark.sql(f"ALTER TABLE {t} WRITE ORDERED BY vehicle, event_t")
        cols = ["vehicle", "event_t", F.timestamp_seconds("event_t").alias("event_ts"),
                "speed", "x", "y"] + (["emit_t"] if "emit_t" in df.columns else [])
        out = _required(df.select(*cols),
                        {"vehicle": "", "event_t": 0, "event_ts": "1970-01-01 00:00:00"})
        out.writeTo(t).append()
    else:
        (df.writeTo(t).using("iceberg")
           .tableProperty("write.parquet.compression-codec", codec)
           .createOrReplace())
        spark.sql(f"ALTER TABLE {t} SET TBLPROPERTIES ({_ICE_PROPS})")
    n = spark.table(t).count()
    print(f"[shared] iceberg {t} codec={codec} rows={n}", flush=True)


# ── stage doris: canonical Parquet -> fresh Doris table (connector) ─────────────

def stage_doris(spark, agg_path, table, add_emit_t=False):
    from pyspark.sql import functions as F
    df = spark.read.parquet(agg_path)
    if add_emit_t:
        df = _with_emit_t(df)
    if _is_raw(df):
        # DDL-parity: raw doris tables carry the derived day-partition col event_dt
        # (3rd column in the DDL; JSON load maps by name, order kept for clarity).
        cols = ["vehicle", "event_t",
                F.from_unixtime("event_t").cast("timestamp").alias("event_dt"),
                "speed", "x", "y"] + (["emit_t"] if "emit_t" in df.columns else [])
        df = df.select(*cols)
    if "cell_id" in df.columns:                 # aggregated sink table has a sink_t column
        df = df.withColumn("sink_t", F.current_timestamp())
    (df.write.format("doris")
        .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
        .option("doris.table.identifier", f"ufms.{table}")
        .option("user", DORIS_USER).option("password", DORIS_PASS)
        .option("doris.sink.properties.format", "json")
        .option("doris.sink.properties.read_json_by_line", "true")
        .mode("append").save())
    print(f"[shared] doris ufms.{table} loaded (rows={df.count()})", flush=True)


def main():
    ap = argparse.ArgumentParser(description="build a shared identical dataset for static axes")
    ap.add_argument("--stage", required=True,
                    choices=["agg", "iceberg", "doris", "subset", "raw_band"])
    ap.add_argument("--band", choices=["dense", "sparse"],
                    help="raw_band stage: cadence band to sample whole vehicles from")
    ap.add_argument("--slice", default="medium")
    ap.add_argument("--agg-path", default="/tmp/shared_agg")
    ap.add_argument("--out-path", default="",
                    help="subset stage: destination Parquet path")
    ap.add_argument("--rows-target", type=int, default=879441,
                    help="subset stage: approximate row count to keep")
    ap.add_argument("--table", default="")
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--codec", default="zstd")
    ap.add_argument("--window-s", type=int, default=0,
                    help="if >0, aggregate by (cell, event-time window of W s) -> larger "
                         "sink-output dataset (realistic scale); 0 = one snapshot per cell")
    ap.add_argument("--add-emit-t", action="store_true",
                    help="iceberg/doris stages: add emit_t (from event_t) so the table "
                         "matches the 6-col streaming raw-sink schema")
    args = ap.parse_args()

    spark = build_spark(f"shared_dataset_{args.stage}")
    spark.sparkContext.setLogLevel("ERROR")
    if args.stage == "agg":
        stage_agg(spark, args.slice, args.agg_path, args.window_s)
    elif args.stage == "subset":
        stage_subset(spark, args.agg_path, args.out_path, args.rows_target)
    elif args.stage == "raw_band":
        stage_raw_band(spark, args.band, args.rows_target, args.out_path or args.agg_path)
    elif args.stage == "iceberg":
        stage_iceberg(spark, args.agg_path, args.table, args.codec, args.add_emit_t)
    else:
        stage_doris(spark, args.agg_path, args.table, args.add_emit_t)
    print("SHARED_STAGE_DONE", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
