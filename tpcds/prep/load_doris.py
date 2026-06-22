"""
Load TPC-DS .dat files into a Doris DB via Stream Load.
SF1 -> DB `tpcds` (existing); SF10 -> DB `tpcds_sf10`. The target DB + its 24 tables
must already exist (apply tpcds/ddl/doris/schema.sql to the DB first).
Usage: python load_doris.py --sf 10 [--db tpcds_sf10] [--table TABLE] [--dat-dir DIR]
"""
import requests, argparse, os, time, base64

DORIS_FE = "stackie1:8030"
DORIS_USER = "root"
DORIS_PASS = "Stackie@DATN253"

TABLES = [
    "call_center", "catalog_page", "catalog_returns", "catalog_sales",
    "customer", "customer_address", "customer_demographics", "date_dim",
    "household_demographics", "income_band", "inventory", "item",
    "promotion", "reason", "ship_mode", "store", "store_returns",
    "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
    "web_sales", "web_site",
]

AUTH = base64.b64encode(f"{DORIS_USER}:{DORIS_PASS}".encode()).decode()


def load_table(tname, dat_dir, db):
    dat_path = os.path.join(dat_dir, f"{tname}.dat")
    if not os.path.exists(dat_path):
        print(f"SKIP {tname}: {dat_path} not found", flush=True)
        return

    url = f"http://{DORIS_FE}/api/{db}/{tname}/_stream_load"
    headers = {
        "Expect": "100-continue",
        "column_separator": "|",
        "format": "csv",
        "max_filter_ratio": "0.01",
    }
    t0 = time.time()
    try:
        # FE returns 307 redirect to BE; follow manually to preserve auth
        redir = requests.put(url, headers=headers, data=b"",
                             auth=(DORIS_USER, DORIS_PASS), timeout=30,
                             allow_redirects=False)
        if redir.status_code == 307:
            be_url = redir.headers["Location"]
        else:
            be_url = url  # unexpected, try direct
        with open(dat_path, "rb") as f:
            resp = requests.put(be_url, headers=headers, data=f, timeout=600)
        elapsed = time.time() - t0
        j = resp.json()
        status = j.get("Status", "?")
        rows = j.get("NumberLoadedRows", "?")
        if status == "Success":
            print(f"OK {tname} rows={rows} t={elapsed:.1f}s", flush=True)
        else:
            msg = j.get("Message", resp.text[:200])
            print(f"ERR {tname} status={status}: {msg[:150]}", flush=True)
    except Exception as e:
        print(f"ERR {tname}: {e}", flush=True)


def main():
    ap = argparse.ArgumentParser(description="load TPC-DS .dat into a Doris DB via Stream Load")
    ap.add_argument("--sf", type=int, default=1, help="scale factor (sets default db + dat-dir)")
    ap.add_argument("--db", default=None, help="target Doris DB (default tpcds for SF1, tpcds_sf<SF>)")
    ap.add_argument("--table", default=None)
    ap.add_argument("--dat-dir", default=None, help="default /tmp/tpcds_raw/sf<SF>_merged")
    args = ap.parse_args()
    db = args.db or ("tpcds" if args.sf == 1 else f"tpcds_sf{args.sf}")
    dat_dir = args.dat_dir or f"/tmp/tpcds_raw/sf{args.sf}_merged"

    tables = [args.table] if args.table else TABLES
    for t in tables:
        load_table(t, dat_dir, db)
    print(f"LOAD_DONE db={db}", flush=True)


if __name__ == "__main__":
    main()
