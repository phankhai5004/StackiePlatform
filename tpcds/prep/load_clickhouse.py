"""
Load SF=1 TPC-DS .dat files into ClickHouse (port 9440).
Usage: python load_clickhouse.py [--table TABLE] [--dat-dir /tmp/tpcds_raw/sf1_merged]
"""
import subprocess, argparse, os, time

CH_PORT = 9440
CH_HOST = "localhost"
DAT_DIR = "/tmp/tpcds_raw/sf1_merged"

TABLES = [
    "call_center", "catalog_page", "catalog_returns", "catalog_sales",
    "customer", "customer_address", "customer_demographics", "date_dim",
    "household_demographics", "income_band", "inventory", "item",
    "promotion", "reason", "ship_mode", "store", "store_returns",
    "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
    "web_sales", "web_site",
]


def preprocess_dat(dat_path):
    """Convert TPC-DS pipe-separated .dat to ClickHouse TabSeparated with \\N for nulls.

    Splitting 'a|b||d' on '|' gives ['a','b','','d'] — exactly the right field count.
    DO NOT strip trailing empty element: 'a|b||' → ['a','b','',''] and the last '' is the
    legitimate last column value (NULL). Stripping it would lose that column.
    """
    rows = []
    with open(dat_path, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            fields = line.rstrip("\n\r").split("|")
            # Empty string → \N (ClickHouse null in TabSeparated)
            rows.append("\t".join(r"\N" if v == "" else v for v in fields) + "\n")
    return "".join(rows).encode("utf-8")


def load_table(tname, dat_dir):
    dat_path = os.path.join(dat_dir, f"{tname}.dat")
    if not os.path.exists(dat_path):
        print(f"SKIP {tname}: {dat_path} not found", flush=True)
        return

    data = preprocess_dat(dat_path)
    cmd = [
        "clickhouse-client", f"--port={CH_PORT}", f"--host={CH_HOST}",
        f"--query=INSERT INTO {tname} FORMAT TabSeparated",
    ]
    t0 = time.time()
    result = subprocess.run(cmd, input=data, capture_output=True)
    elapsed = time.time() - t0
    if result.returncode == 0:
        cnt_result = subprocess.run(
            ["clickhouse-client", "--port", str(CH_PORT), "--host", CH_HOST,
             "--query", f"SELECT count() FROM {tname}"],
            capture_output=True, text=True
        )
        rows = cnt_result.stdout.strip()
        print(f"OK {tname} rows={rows} t={elapsed:.1f}s", flush=True)
    else:
        err = result.stderr.decode(errors="replace")
        print(f"ERR {tname}: {err[:300]}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--table", default=None)
    ap.add_argument("--dat-dir", default=DAT_DIR)
    args = ap.parse_args()

    tables = [args.table] if args.table else TABLES
    for t in tables:
        load_table(t, args.dat_dir)
    print("LOAD_DONE", flush=True)


if __name__ == "__main__":
    main()
