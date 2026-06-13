"""
Load SF=1 TPC-DS .dat files into Doris `tpcds` DB via Stream Load.
Usage: python load_doris.py [--table TABLE] [--dat-dir /tmp/tpcds_raw/sf1_merged]
"""
import requests, argparse, os, time, base64

DORIS_FE = "stackie1:8030"
DORIS_DB = "tpcds"
DORIS_USER = "root"
DORIS_PASS = "Stackie@DATN253"
DAT_DIR = "/tmp/tpcds_raw/sf1_merged"

TABLES = [
    "call_center", "catalog_page", "catalog_returns", "catalog_sales",
    "customer", "customer_address", "customer_demographics", "date_dim",
    "household_demographics", "income_band", "inventory", "item",
    "promotion", "reason", "ship_mode", "store", "store_returns",
    "store_sales", "time_dim", "warehouse", "web_page", "web_returns",
    "web_sales", "web_site",
]

AUTH = base64.b64encode(f"{DORIS_USER}:{DORIS_PASS}".encode()).decode()


def load_table(tname, dat_dir):
    dat_path = os.path.join(dat_dir, f"{tname}.dat")
    if not os.path.exists(dat_path):
        print(f"SKIP {tname}: {dat_path} not found", flush=True)
        return

    url = f"http://{DORIS_FE}/api/{DORIS_DB}/{tname}/_stream_load"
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
