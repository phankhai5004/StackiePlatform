import boto3
import math
import os
import sys
from botocore.client import Config
from tqdm import tqdm

ENDPOINT = "http://stackie1:9000"
ACCESS_KEY = "stackie"
SECRET_KEY = "Stackie@DATN253"
BUCKET = "stackie"
LOCAL_DIR = "output"

def upload(num_folders: int):
    s3 = boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        aws_access_key_id=ACCESS_KEY,
        aws_secret_access_key=SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )

    files = sorted(
        f for f in os.listdir(LOCAL_DIR) if os.path.isfile(os.path.join(LOCAL_DIR, f))
    )
    total = len(files)
    if total == 0:
        print("No files found in output/")
        return

    per_folder = math.ceil(total / num_folders)
    print(f"Uploading {total} files into {num_folders} folders (~{per_folder} files each)")

    with tqdm(total=total, unit="file") as bar:
        for idx, filename in enumerate(files):
            folder_num = idx // per_folder
            s3_key = f"folder_{folder_num:03d}/{filename}"
            s3.upload_file(os.path.join(LOCAL_DIR, filename), BUCKET, s3_key)
            bar.set_postfix(file=s3_key, refresh=False)
            bar.update(1)

    print("Done.")

if __name__ == "__main__":
    if len(sys.argv) != 2 or not sys.argv[1].isdigit():
        print(f"Usage: python {sys.argv[0]} <num_folders>")
        sys.exit(1)
    upload(int(sys.argv[1]))
