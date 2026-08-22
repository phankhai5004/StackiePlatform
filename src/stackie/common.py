"""Shared utilities for idea6 top-K streaming pipeline."""
import json
import os as _os
import time
import random
from datetime import datetime, timezone

# Cluster. The literals are the bd/stackie defaults; every one is env-overridable so
# the same code runs against a laptop-local stack (see cluster/local_demo.sh) without
# touching the jobs. Unset env == cluster behaviour, unchanged.
KAFKA_BOOTSTRAP = _os.environ.get("KAFKA_BOOTSTRAP",
                                  "stackie1:9092,stackie2:9092,stackie3:9092")
KAFKA_TOPIC = _os.environ.get("KAFKA_TOPIC", "ufms.telemetry")
DORIS_FE = _os.environ.get("DORIS_FE", "stackie1")
DORIS_MYSQL_PORT = int(_os.environ.get("DORIS_MYSQL_PORT", 9030))
DORIS_HTTP_PORT = int(_os.environ.get("DORIS_HTTP_PORT", 8030))
DORIS_USER = _os.environ.get("DORIS_USER", "root")
DORIS_PASS = _os.environ.get("DORIS_PASS", "Stackie@DATN253")
DORIS_DB = _os.environ.get("DORIS_DB", "ufms")

# Sink flavour for write_doris_df(): "doris" (cluster) or "mysql" (local demo, a
# MariaDB/MySQL stand-in reached over the same MySQL protocol Doris speaks).
SINK_BACKEND = _os.environ.get("SINK_BACKEND", "doris")

# Window (seconds) — env-overridable for SS6 watermark sweep
WINDOW_SIZE_S = int(_os.environ.get("WINDOW_SIZE_S", 300))   # 5 min
SLIDE_SIZE_S  = int(_os.environ.get("SLIDE_SIZE_S",   10))   # 10 s
WATERMARK_S   = int(_os.environ.get("WATERMARK_S",    30))   # late event tolerance

# Sketch defaults
K = 10
EPSILON_DEFAULT = 0.01
H3_RESOLUTION = 8

# Slices for benchmark (event_date ranges)
SLICES = {
    "small":  ("2025-06-20", "2025-06-20", 5),
    "medium": ("2025-06-16", "2025-06-22", 50),
    "large":  ("2025-06-01", "2025-06-30", None),
}

# --- h3 compat (v3 and v4) ---
try:
    import h3 as _h3
    if hasattr(_h3, "latlng_to_cell"):  # v4
        def geo_to_h3(lat: float, lng: float, res: int = H3_RESOLUTION) -> str:
            return _h3.latlng_to_cell(lat, lng, res)
    else:  # v3
        def geo_to_h3(lat: float, lng: float, res: int = H3_RESOLUTION) -> str:
            return _h3.geo_to_h3(lat, lng, res)
except ImportError:
    def geo_to_h3(lat: float, lng: float, res: int = H3_RESOLUTION) -> str:
        # Fallback: encode lat/lon as a pseudo-cell string (for testing without h3)
        return f"noh3_{lat:.3f}_{lng:.3f}"


def get_windows(t: int, window_size: int = WINDOW_SIZE_S,
                slide: int = SLIDE_SIZE_S) -> list:
    """All (window_start, window_end) pairs whose interval contains time t (epoch s)."""
    ws_max = (t // slide) * slide
    ws_min = ws_max - window_size + slide
    return [(ws, ws + window_size) for ws in range(ws_min, ws_max + slide, slide)]


def ts_to_dt(epoch_s) -> str:
    """Epoch seconds → Doris DATETIME string (UTC)."""
    return datetime.fromtimestamp(float(epoch_s), tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def write_doris_df(df, table: str) -> None:
    """Write a Spark DataFrame to Doris through the native spark-doris-connector
    (`format("doris")`). Preferred path for Spark/Flink jobs; `stream_load` below is
    the HTTP fallback for non-JVM Python jobs that have no connector.

    The connector does Doris Stream Load under the hood (that is the correct native
    write); it is NOT the hand-rolled HTTP helper the implementation policy forbids.

    With SINK_BACKEND=mysql the sink is a local MariaDB/MySQL instead, written through
    Spark's native JDBC source (mysql-connector-j). Same DataFrame contract either way.
    """
    if SINK_BACKEND == "mysql":
        (df.write.format("jdbc")
            .option("url", f"jdbc:mysql://{DORIS_FE}:{DORIS_MYSQL_PORT}/{DORIS_DB}"
                           "?rewriteBatchedStatements=true&useSSL=false"
                           "&allowPublicKeyRetrieval=true")
            .option("dbtable", table)
            .option("driver", "com.mysql.cj.jdbc.Driver")
            .option("user", DORIS_USER).option("password", DORIS_PASS)
            .mode("append").save())
        return

    (df.write.format("doris")
        .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
        .option("doris.table.identifier", f"{DORIS_DB}.{table}")
        .option("user", DORIS_USER)
        .option("password", DORIS_PASS)
        .mode("append").save())


def stream_load(table: str, rows: list) -> bool:
    """Bulk-insert rows into Doris via HTTP Stream Load (JSON Lines).

    Doris FE returns a 307 redirect to the target BE; the auth header
    must be re-sent on the redirected request (requests drops it by default).
    """
    import requests
    if not rows:
        return True
    label = f"topk_{table}_{int(time.time())}_{random.randint(0, 99999):05d}"
    payload = "\n".join(json.dumps(r) for r in rows).encode("utf-8")
    url = f"http://{DORIS_FE}:{DORIS_HTTP_PORT}/api/{DORIS_DB}/{table}/_stream_load"
    headers = {
        "label": label,
        "format": "json",
        "read_json_by_line": "true",
        "Expect": "100-continue",
        "timeout": "30",
    }
    auth = (DORIS_USER, DORIS_PASS)
    try:
        # Step 1: send to FE without following redirect so auth is preserved
        r1 = requests.put(url, data=payload, headers=headers, auth=auth,
                          allow_redirects=False, timeout=60)
        # Step 2: manually follow 307 → BE, re-attach auth
        if r1.status_code in (301, 302, 307, 308):
            be_url = r1.headers.get("Location", url)
            resp = requests.put(be_url, data=payload, headers=headers, auth=auth,
                                allow_redirects=False, timeout=60)
        else:
            resp = r1
        result = resp.json()
        status = result.get("Status", "")
        if status not in ("Success", "Publish Timeout"):
            print(f"[stream_load] {table} label={label} status={status} "
                  f"msg={result.get('Message', '')}")
            return False
        return True
    except Exception as e:
        print(f"[stream_load] {table} error: {e}")
        return False
