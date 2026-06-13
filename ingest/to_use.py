"""
Convert base64 parquet shards → Parquet using UFMS protobuf schema.

Each row in the parquet is a base64-encoded BaseMessage. This script
filters by MsgType and extracts the matching sub-message fields.

Set MSG_TYPE to one of:
    "WayPoint"    → MsgType 100, field: msgWayPoint
    "BusWayPoint" → MsgType 102, field: msgBusWayPoint  (data observed in base64/)

Output: output/part_00000.parquet, part_00001.parquet, … (500k records each)
"""

import sys
from pathlib import Path

import pandas as pd
from tqdm import tqdm

# ── config ────────────────────────────────────────────────────────────────────

MSG_TYPE = "BusWayPoint"  # change to "WayPoint" if needed
CHUNK_SIZE = 500_000

BASE64_DIR = Path("/root/Downloads/") / "base64"
OUT_DIR = Path(__file__).parent / "output"

# ── field extraction ──────────────────────────────────────────────────────────

_EXTRACT = {
    "WayPoint": {
        "msg_type_value": 100,
        "sub_field": "msgWayPoint",
        "columns": [
            "vehicle",
            "driver",
            "speed",
            "datetime",
            "x",
            "y",
            "z",
            "heading",
            "ignition",
            "door",
            "aircon",
            "maxvalidspeed",
            "vss",
            "location",
        ],
    },
    "BusWayPoint": {
        "msg_type_value": 102,
        "sub_field": "msgBusWayPoint",
        "columns": [
            "vehicle",
            "driver",
            "speed",
            "datetime",
            "x",
            "y",
            "z",
            "heading",
            "ignition",
            "aircon",
            "door_up",
            "door_down",
            "sos",
            "working",
            "analog1",
            "analog2",
        ],
    },
}


def decode_parquet(parquet_path: Path, cfg: dict) -> tuple[list[dict], int]:
    """Decode one shard; return (matched_records, skipped_count)."""
    import base64

    from stackie import ufms_pb2

    df = pd.read_parquet(parquet_path)
    col = df.columns[0]

    records = []
    skipped = 0

    for val in tqdm(df[col], desc=parquet_path.name, unit="msg", leave=False):
        try:
            raw = base64.b64decode(val)
            msg = ufms_pb2.BaseMessage()
            msg.ParseFromString(raw)
            if msg.msgType == cfg["msg_type_value"]:
                sub = getattr(msg, cfg["sub_field"])
                records.append({c: getattr(sub, c) for c in cfg["columns"]})
            else:
                skipped += 1
        except Exception:
            skipped += 1

    return records, skipped


def flush(buf: list[dict], columns: list[str], part_idx: int) -> None:
    out = OUT_DIR / f"part_{part_idx:05d}.parquet"
    pd.DataFrame(buf, columns=columns).to_parquet(out, index=False)
    print(f"  wrote {out.name}  ({len(buf):,} rows)")


def main() -> None:
    if MSG_TYPE not in _EXTRACT:
        print(f"Unknown MSG_TYPE '{MSG_TYPE}'. Choose from: {list(_EXTRACT)}")
        sys.exit(1)

    cfg = _EXTRACT[MSG_TYPE]
    OUT_DIR.mkdir(exist_ok=True)

    parquet_files = sorted(BASE64_DIR.glob("*.parquet"))
    if not parquet_files:
        print(f"No .parquet files found in {BASE64_DIR}")
        sys.exit(1)

    print(f"Extracting {MSG_TYPE} (msgType={cfg['msg_type_value']}) → {OUT_DIR}/\n")

    buf = []
    part_idx = 0
    total_rows = 0
    total_skip = 0

    for pf in tqdm(parquet_files, desc="files", unit="file"):
        records, skipped = decode_parquet(pf, cfg)
        total_skip += skipped
        buf.extend(records)
        total_rows += len(records)

        while len(buf) >= CHUNK_SIZE:
            flush(buf[:CHUNK_SIZE], cfg["columns"], part_idx)
            buf = buf[CHUNK_SIZE:]
            part_idx += 1

        print(f"{pf.name:30s}  rows={len(records):>7}  skipped={skipped:>7}")

    if buf:
        flush(buf, cfg["columns"], part_idx)
        part_idx += 1

    print(
        f"\nDone. {total_rows:,} records → {part_idx} file(s)  (skipped {total_skip:,})"
    )


if __name__ == "__main__":
    main()
