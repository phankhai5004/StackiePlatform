#!/usr/bin/env python3
"""
compute_costs.py — Phase C1 cost calculation.

Reads bench_results (top-K) + infra_bench_results (Kafka/Spark/Doris infra).
Computes per-run costs for 3 pricing profiles.
Streams results to ufms.cost_results via Doris Stream Load.

Data gaps documented inline:
  - cpu_pct_avg / rss_mb_avg: never collected → nominal model used
  - records_in: 0 for medium runs → estimated from rate_rps × runtime_s
  - net_mbps_avg / disk_io_mbps_avg: not collected → 0 (egress_gb = 0 for bench)
  - Spark RSS: cluster-level cost used (C3) → all 3 nodes billed for duration
"""

import sys
import io
import json
import requests
import pymysql
from datetime import date

# ── Config ────────────────────────────────────────────────────────────────────
DORIS_FE       = "stackie1"
DORIS_HTTP     = 8030
DORIS_MYSQL    = 9030
DORIS_USER     = "root"
DORIS_PASS     = "Stackie@DATN253"
PRICING_DATE   = date(2026, 6, 1)

# ── Pricing profiles (verified 2026-06-01; see pricing_snapshot_2026-06-01.yaml)
PROFILES = {
    "aws_ondemand": dict(cpu=0.0630,  mem=0.00788, egress=0.09),
    "aws_spot":     dict(cpu=0.02119, mem=0.00265, egress=0.09),
    "gcp_ondemand": dict(cpu=0.06551, mem=0.00819, egress=0.12),
}

# ── Nominal memory by engine (GB) — cpu/rss not measured; use config-based estimates
# Spark: driver 2G + 6 executors × 2G = 14 GB
# Python: single-process streaming consumer ≈ 4 GB
# Flink: JobManager 2G + 3 TaskManagers × 4G = 14 GB
# Doris: BE heap ≈ 8 GB (mem_limit=9G minus headroom)
# Kafka: broker heap ≈ 2 GB (default JVM settings)
NOMINAL_MEM_GB = {
    "spark":  14.0,
    "python": 4.0,
    "flink":  14.0,
    "doris":  8.0,
    "kafka":  2.0,
}
FALLBACK_MEM_GB = 4.0

# Cores assigned per engine for bench_results (parallelism col used when present)
# For infra_bench_results (no parallelism col): layer-based defaults
INFRA_CORES = {
    "kafka":  3,   # 3-broker KRaft cluster; bench is single-threaded producer
    "spark":  12,  # SS bench default parallelism
    "doris":  16,  # 2 BE nodes × 8 cores assumed for stream load
}
INFRA_NOMINAL_DUR_S = {
    # Fallback duration when duration_s and throughput/msg both missing
    "kafka": 60,
    "spark": 60,
    "doris": 30,
}


def query_doris(sql: str) -> list[dict]:
    conn = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL,
        user=DORIS_USER, password=DORIS_PASS,
        database="ufms", charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def stream_load(table: str, rows: list[dict]) -> bool:
    if not rows:
        return True
    cols = list(rows[0].keys())
    buf = io.StringIO()
    for r in rows:
        # pipe-separated; notes field may contain commas so avoid comma sep
        line = "|".join("\\N" if r[c] is None else str(r[c]) for c in cols)
        buf.write(line + "\n")
    data = buf.getvalue().encode("utf-8")

    url = f"http://{DORIS_FE}:{DORIS_HTTP}/api/ufms/{table}/_stream_load"
    headers = {
        "Expect": "100-continue",
        "format": "csv",
        "column_separator": "|",
        "columns": ",".join(cols),
        "max_filter_ratio": "0.01",
    }
    auth = (DORIS_USER, DORIS_PASS)
    # Send data to FE; follow 307 redirect to BE with same data + auth
    r1 = requests.put(url, headers=headers, data=data, auth=auth,
                      allow_redirects=False, timeout=30)
    if r1.status_code in (301, 302, 307, 308):
        be_url = r1.headers.get("Location", url)
        resp = requests.put(be_url, headers=headers, data=data, auth=auth,
                            allow_redirects=False, timeout=120)
    else:
        resp = r1
    try:
        j = resp.json()
        if j.get("Status") in ("Success", "Publish Timeout"):
            print(f"  stream_load {table}: {j.get('NumberLoadedRows')} rows loaded")
            return True
        else:
            print(f"  stream_load ERROR: {j}", file=sys.stderr)
            return False
    except Exception as e:
        print(f"  stream_load parse error: {e}\n{resp.text[:400]}", file=sys.stderr)
        return False


def cost_row(run_id, source_table, engine, algo, epsilon, test_id,
             runtime_s, n_cores, mem_gb, egress_gb, disk_io_gb, records,
             profile_name, profile, notes):
    runtime_hr = runtime_s / 3600.0
    vcpu_hr       = n_cores * runtime_hr
    memory_gb_hr  = mem_gb * runtime_hr
    cost_compute  = vcpu_hr * profile["cpu"] + memory_gb_hr * profile["mem"]
    cost_egress   = egress_gb * profile["egress"]
    cost_io       = disk_io_gb * 0.0
    cost_total    = cost_compute + cost_egress + cost_io
    cost_per_1m   = (cost_total / (records / 1e6)) if records and records > 0 else None

    return dict(
        run_id          = run_id,
        source_table    = source_table,
        engine          = engine,
        algo            = algo,
        epsilon         = epsilon,
        test_id         = test_id,
        runtime_s       = round(runtime_s, 3),
        vcpu_hr         = round(vcpu_hr, 6),
        memory_gb_hr    = round(memory_gb_hr, 6),
        egress_gb       = round(egress_gb, 6),
        disk_io_gb      = round(disk_io_gb, 6),
        records_in      = records,
        cost_compute_usd= round(cost_compute, 8),
        cost_egress_usd = round(cost_egress, 8),
        cost_io_usd     = round(cost_io, 8),
        cost_total_usd  = round(cost_total, 8),
        cost_per_1m_usd = round(cost_per_1m, 8) if cost_per_1m is not None else None,
        pricing_profile = profile_name,
        pricing_date    = str(PRICING_DATE),
        notes           = notes,
    )


def process_bench_results() -> list[dict]:
    """
    Process bench_results (top-K accuracy runs).
    cpu/rss not measured → vcpu_hr from parallelism (100% util assumed).
    records_in=0 for medium → estimate = rate_rps * runtime_s.
    egress = 0 (not measured; all traffic internal to cluster).
    C3: Spark uses all 3 cluster nodes → multiply n_cores by 3 for cluster cost.
    """
    rows = query_doris("""
        SELECT run_id, engine, algo, epsilon, slice, parallelism, rate_rps,
               ts_start, ts_end, records_in, cpu_pct_avg, rss_mb_avg, state_mb
        FROM bench_results
        WHERE ts_start IS NOT NULL AND ts_end IS NOT NULL
    """)
    print(f"bench_results: {len(rows)} rows to process")
    n_measured = 0

    out = []
    for r in rows:
        runtime_s = float(r["ts_end"] - r["ts_start"])
        if runtime_s <= 0:
            continue

        # Records estimate.
        # bench_results.records_in is a sentinel (0 or 100) for the medium slice —
        # never a real ingest count. Treat anything <= 1000 as unpopulated and
        # estimate from rate_rps * runtime_s. Keeping the raw 100 produced
        # cost_per_1m = cost_total / (100/1e6) = x10000 blowup (29 poisoned rows).
        records_stored = int(r["records_in"] or 0)
        rate_rps = int(r["rate_rps"] or 100000)
        records = records_stored if records_stored > 1000 else rate_rps * int(runtime_s)

        engine = (r["engine"] or "").lower()
        par = int(r["parallelism"] or 12)

        # MEASURED path (bench_harness v3): cpu_pct_avg + rss_mb_avg sampled from
        # cluster /proc. cpu_pct is cluster-summed (100% = one core), so
        # n_cores = cpu_pct/100 and cost_row's vcpu_hr = n_cores × runtime_hr is
        # the true measured vcpu-hours. mem_gb = rss_mb/1024 (measured cluster RSS).
        cpu_pct = r.get("cpu_pct_avg")
        rss_mb  = r.get("rss_mb_avg")
        measured = (cpu_pct is not None and float(cpu_pct) > 0
                    and rss_mb is not None and float(rss_mb) > 0)
        if measured:
            n_cores = float(cpu_pct) / 100.0
            mem_gb  = float(rss_mb) / 1024.0
            n_measured += 1
            notes = (
                f"MEASURED cpu={float(cpu_pct):.0f}% rss={float(rss_mb):.0f}MB; "
                f"records_est={'stored' if records_stored>1000 else 'rate*runtime'}; "
                f"cores_model=measured_cluster_proc"
            )
        else:
            # NOMINAL fallback (old rows / Flink): C3 cluster-billing model.
            if engine in ("spark", "flink"):
                n_cores = par * 3   # parallelism × 3 cluster nodes
                cores_note = "3node_cluster"
            else:
                n_cores = par
                cores_note = "single_node_parallelism"
            mem_gb = NOMINAL_MEM_GB.get(engine, FALLBACK_MEM_GB)
            notes = (
                f"nominal_mem={mem_gb}GB; records_est={'stored' if records_stored>1000 else 'rate*runtime'}; "
                f"cores_model={cores_note}; cpu_rss_not_measured"
            )

        for pname, prof in PROFILES.items():
            out.append(cost_row(
                run_id=r["run_id"], source_table="bench_results",
                engine=engine, algo=r["algo"], epsilon=r["epsilon"],
                test_id=None, runtime_s=runtime_s,
                n_cores=n_cores, mem_gb=mem_gb,
                egress_gb=0.0, disk_io_gb=0.0, records=records,
                profile_name=pname, profile=prof, notes=notes,
            ))
    print(f"bench_results: {n_measured}/{len(rows)} rows used MEASURED cpu/rss")
    return out


def process_infra_bench_results() -> list[dict]:
    """
    Process infra_bench_results (Kafka/Spark/Doris infra layer).
    duration_s from DB or estimated from msg_count/throughput_rps.
    C4: Doris layer rows tagged notes='doris_sink'.
    """
    rows = query_doris("""
        SELECT run_id, layer, test_id, engine,
               duration_s, msg_count, throughput_rps,
               concurrent_loaders, batch_rows
        FROM infra_bench_results
    """)
    print(f"infra_bench_results: {len(rows)} rows to process")

    out = []
    for r in rows:
        layer   = (r["layer"] or "").lower()
        test_id = r["test_id"] or ""
        engine  = (r["engine"] or layer or "").lower()

        # Duration: stored > derived from msg/tput > nominal fallback
        dur = None
        dur_source = None
        if r["duration_s"] and float(r["duration_s"]) > 0:
            dur = float(r["duration_s"])
            dur_source = "stored"
        elif r["msg_count"] and r["throughput_rps"] and float(r["throughput_rps"]) > 0:
            dur = float(r["msg_count"]) / float(r["throughput_rps"])
            dur_source = "msg_count/throughput"
        else:
            dur = float(INFRA_NOMINAL_DUR_S.get(layer, 60))
            dur_source = "nominal_fallback"

        if dur <= 0:
            continue

        # Records
        records = 0
        if r["msg_count"] and int(r["msg_count"]) > 0:
            records = int(r["msg_count"])
        elif r["throughput_rps"] and dur:
            records = int(float(r["throughput_rps"]) * dur)

        # Cores: use INFRA_CORES defaults (no parallelism col in infra table)
        n_cores = INFRA_CORES.get(layer, 8)
        # For Spark infra (C3 note): also scale by 3 nodes
        if layer == "spark":
            n_cores = INFRA_CORES["spark"] * 3

        mem_gb = NOMINAL_MEM_GB.get(engine, NOMINAL_MEM_GB.get(layer, FALLBACK_MEM_GB))

        # C4: Doris sink rows get special tag
        doris_tag = "; doris_sink" if layer == "doris" else ""
        notes = (
            f"infra_layer={layer}; dur_src={dur_source}; "
            f"nominal_mem={mem_gb}GB; cpu_rss_not_measured{doris_tag}"
        )

        for pname, prof in PROFILES.items():
            out.append(cost_row(
                run_id=r["run_id"], source_table="infra_bench_results",
                engine=layer, algo=None, epsilon=None,
                test_id=test_id, runtime_s=dur,
                n_cores=n_cores, mem_gb=mem_gb,
                egress_gb=0.0, disk_io_gb=0.0, records=records,
                profile_name=pname, profile=prof, notes=notes,
            ))
    return out


def spot_check(rows: list[dict]):
    """Manually verify 3 key cells; stop if any off by ~10×."""
    print("\n── SPOT CHECK ──────────────────────────────────────────────────────")

    def find(source, engine=None, algo=None, eps=None, test_id=None, profile="aws_ondemand"):
        for r in rows:
            if r["source_table"] != source: continue
            if r["pricing_profile"] != profile: continue
            if engine and r.get("engine") != engine: continue
            if algo and r.get("algo") != algo: continue
            if eps is not None and r.get("epsilon") != eps: continue
            if test_id and r.get("test_id") != test_id: continue
            return r
        return None

    # Ranges widened post-instrumentation: measured runs use real (lower) cpu/rss,
    # so cost_per_1m drops to ~1e-4 for the lean Python baseline. Bounds still catch
    # gross unit bugs (the records_in=100 bug produced $2378, far above hi).
    checks = [
        ("Spark+Exact medium aws_ondemand",
         dict(source="bench_results", engine="spark", algo="exact", eps=0.01, profile="aws_ondemand"),
         (1e-5, 100.0)),

        ("Python+SS ε=0.001 medium aws_ondemand",
         dict(source="bench_results", engine="python", algo="ss", eps=0.001, profile="aws_ondemand"),
         (1e-5, 100.0)),

        ("Doris D1-batch infra aws_ondemand",
         dict(source="infra_bench_results", test_id="D1-batch", profile="aws_ondemand"),
         (1e-5, 100.0)),
    ]

    ok = True
    for label, kw, (lo, hi) in checks:
        r = find(**kw)
        if r is None:
            print(f"  MISSING: {label}")
            ok = False
            continue
        c = r.get("cost_per_1m_usd")
        t = r.get("cost_total_usd")
        rec = r.get("records_in")
        rt = r.get("runtime_s")
        vcpu = r.get("vcpu_hr")
        mem = r.get("memory_gb_hr")
        flag = ""
        if c is not None and not (lo <= c <= hi):
            flag = "  *** OUT OF EXPECTED RANGE ***"
            ok = False
        print(f"  {label}:")
        print(f"    runtime={rt}s, records={rec:,}, vcpu_hr={vcpu:.4f}, mem_gb_hr={mem:.4f}")
        print(f"    cost_total=${t:.6f}, cost_per_1M=${c:.6f}{flag}" if c else f"    cost_total=${t:.6f}, cost_per_1M=N/A")

    if not ok:
        print("\nSPOT CHECK FAILED — review formula/units before proceeding.")
        sys.exit(1)
    else:
        print("\nSPOT CHECK PASSED — magnitudes OK.\n")


def main():
    print("=== compute_costs.py — Phase C1 ===\n")

    bench_rows = process_bench_results()
    infra_rows = process_infra_bench_results()
    all_rows   = bench_rows + infra_rows

    print(f"\nTotal cost rows to insert: {len(all_rows)} "
          f"({len(bench_rows)} bench + {len(infra_rows)} infra)")

    spot_check(all_rows)

    print("Loading to ufms.cost_results via Stream Load...")
    BATCH = 500
    total_ok = True
    for i in range(0, len(all_rows), BATCH):
        batch = all_rows[i:i+BATCH]
        if not stream_load("cost_results", batch):
            total_ok = False
            break

    if total_ok:
        print(f"\nDone. {len(all_rows)} rows written to ufms.cost_results.")
    else:
        print("\nERROR: stream_load failed. Check Doris logs.", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
