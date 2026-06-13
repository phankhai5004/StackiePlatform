"""
Download parquet files from s3://stackie/{folder_000,001,002} in batches,
insert into DuckDB, then delete the local copies.

Credentials from utils.py S3 configuration.

Usage:
  python duckdb_s3.py              # default batch size 50
  python duckdb_s3.py --batch 100
"""

import argparse
import tempfile
from pathlib import Path

import boto3
import duckdb
from botocore.client import Config
from tqdm import tqdm

S3_ENDPOINT   = "stackie1:9000"
S3_ACCESS_KEY = "stackie"
S3_SECRET_KEY = "Stackie@DATN253"
S3_BUCKET     = "stackie"
S3_FOLDERS    = ["folder_000", "folder_001", "folder_002"]
DB_FILE       = "waypoints.duckdb"


def make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=f"http://{S3_ENDPOINT}",
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_parquet_keys(s3) -> list[str]:
    paginator = s3.get_paginator("list_objects_v2")
    keys = []
    for folder in S3_FOLDERS:
        folder_keys = [
            obj["Key"]
            for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=f"{folder}/")
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".parquet") and obj["Size"] > 0
        ]
        print(f"  {folder}: {len(folder_keys):,} files")
        keys.extend(folder_keys)
    return sorted(keys)


def download_batch(s3, keys: list[str], tmpdir: Path) -> list[Path]:
    local_files = []
    for key in keys:
        dest = tmpdir / key.replace("/", "_")
        s3.download_file(S3_BUCKET, key, str(dest))
        local_files.append(dest)
    return local_files


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=50, help="Files per batch (default: 50)")
    args = parser.parse_args()

    s3 = make_s3_client()

    print(f"Listing parquet files from {len(S3_FOLDERS)} folders …")
    keys = list_parquet_keys(s3)
    print(f"Total: {len(keys):,} files  |  batch size: {args.batch}\n")

    con = duckdb.connect(DB_FILE)
    table_created = False
    skipped: list[str] = []

    batches = [keys[i:i + args.batch] for i in range(0, len(keys), args.batch)]

    with tqdm(total=len(keys), unit="file", desc="Loading") as bar:
        for batch in batches:
            with tempfile.TemporaryDirectory() as tmpdir:
                # Download
                bar.set_postfix(stage="downloading")
                try:
                    local_files = download_batch(s3, batch, Path(tmpdir))
                except Exception as e:
                    tqdm.write(f"  SKIP batch (download error): {e}")
                    skipped.extend(batch)
                    bar.update(len(batch))
                    continue

                # Insert
                bar.set_postfix(stage="inserting")
                glob = str(Path(tmpdir) / "*.parquet")
                try:
                    if not table_created:
                        con.execute(f"CREATE OR REPLACE TABLE waypoints AS SELECT * FROM read_parquet('{glob}')")
                        table_created = True
                    else:
                        con.execute(f"INSERT INTO waypoints SELECT * FROM read_parquet('{glob}')")
                except Exception as e:
                    tqdm.write(f"  SKIP batch (insert error): {e}")
                    skipped.extend(batch)

                # tmpdir is deleted automatically here
                bar.update(len(batch))
                bar.set_postfix(stage="done", skipped=len(skipped))

    print(f"\nLoaded {len(keys) - len(skipped):,} / {len(keys):,} files.")
    if skipped:
        print(f"Skipped {len(skipped)} files:")
        for k in skipped:
            print(f"  {k}")

    row = con.execute("SELECT COUNT(*) FROM waypoints").fetchone()[0]
    schema = con.execute("DESCRIBE waypoints").fetchdf()
    print(f"\nRow count : {row[0]:,}")
    print(f"Schema:\n{schema.to_string(index=False)}")
    con.close()
    print(f"\nDatabase saved to: {DB_FILE}")


if __name__ == "__main__":
    main()
