#!/usr/bin/env python3
"""
Export a size x cadence grid parquet dataset (built by bench/build_shared_dataset.py
--stage raw_band, stored at s3a://<bucket>/shared/<dataset>/) to partitioned CSV under
data/<out>/part-*.csv for the Kafka producer (engines/producer/producer.py --csv-dir).

The grid parquet carries the canonical 5 raw columns (vehicle, event_t, speed, x, y);
the producer's _row_to_msg needs vehicle, x, y, speed, heading (+ optional datetime), so
we emit header  vehicle,datetime,speed,x,y,heading  with datetime=event_t and heading=0
(the raw sink projects only vehicle/event_t/speed/x/y, and A1 runs PRODUCER_REALTIME=1 so
event_t is re-stamped at send time anyway).

One CSV part per parquet part (preserves the producer's per-part parallelism). Reads via
boto3+pyarrow on the control host (no Spark needed; grid parquet is small).

  python bench/export_grid_csv.py --dataset raw_dense_1m --out data/dense1m
"""
import argparse, csv, os
import boto3, pyarrow as pa, pyarrow.parquet as pq

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", required=True, help="S3 prefix name, e.g. raw_dense_1m")
ap.add_argument("--out", required=True, help="local output dir, e.g. data/dense1m")
ap.add_argument("--endpoint", default=os.environ.get("S3_ENDPOINT", "http://stackie1:9000"))
ap.add_argument("--bucket", default=os.environ.get("S3_BUCKET", "stackie-thesis"))
ap.add_argument("--key", default=os.environ.get("S3_ACCESS_KEY", "rustfsadmin"))
ap.add_argument("--secret", default=os.environ.get("S3_SECRET", "1234abcd"))
a = ap.parse_args()

s3 = boto3.client("s3", endpoint_url=a.endpoint,
                  aws_access_key_id=a.key, aws_secret_access_key=a.secret)
prefix = f"shared/{a.dataset}/"
keys = sorted(o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=a.bucket, Prefix=prefix)
              for o in page.get("Contents", []) if o["Key"].endswith(".parquet"))
if not keys:
    raise SystemExit(f"no parquet under s3://{a.bucket}/{prefix}")

os.makedirs(a.out, exist_ok=True)
total = 0
for part, key in enumerate(keys):
    body = s3.get_object(Bucket=a.bucket, Key=key)["Body"].read()
    tbl = pq.read_table(pa.BufferReader(body), columns=["vehicle", "event_t", "speed", "x", "y"])
    veh = tbl.column("vehicle").to_pylist(); et = tbl.column("event_t").to_pylist()
    sp = tbl.column("speed").to_pylist(); xs = tbl.column("x").to_pylist(); ys = tbl.column("y").to_pylist()
    with open(os.path.join(a.out, f"part-{part:03d}.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["vehicle", "datetime", "speed", "x", "y", "heading"])
        for i in range(len(veh)):
            w.writerow([veh[i], et[i], sp[i], xs[i], ys[i], 0])
    total += len(veh)
print(f"wrote {total} rows -> {a.out} ({len(keys)} parts)")
