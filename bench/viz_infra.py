"""Generate infra benchmark figures for thesis Ch.7."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))

import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import pandas as pd, pymysql

OUT = Path(__file__).parent.parent / "thesis_report" / "graphics" / "Evaluation"
OUT.mkdir(parents=True, exist_ok=True)

def fetch(sql, **kw):
    conn = pymysql.connect(host="stackie1", port=9030, user="root",
                           password="Stackie@DATN253", database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn.cursor() as c:
        c.execute(sql)
        rows = c.fetchall()
    conn.close()
    df = pd.DataFrame(rows)
    # Cast numeric-looking columns
    for col in df.columns:
        try:
            df[col] = pd.to_numeric(df[col])
        except (ValueError, TypeError):
            pass
    return df

plt.rcParams.update({"font.size": 11, "axes.titlesize": 12,
                     "figure.dpi": 150, "savefig.bbox": "tight"})

# ── Fig 1: Kafka ceiling — K1 raw vs K4 realistic ───────────────────────────
df = fetch("""
    SELECT test_id, rate_target_rps, rate_actual_rps, p99_ms
    FROM infra_bench_results WHERE layer='kafka'
    AND test_id IN ('K1-raw','K4-realistic')
    ORDER BY test_id, rate_target_rps
""")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4))
# throughput
k4 = df[df.test_id=='K4-realistic'].sort_values('rate_target_rps')
k1 = df[df.test_id=='K1-raw']
labels = ['3k','10k','30k','max']
ax1.bar(labels, list(k4['rate_actual_rps']/1000), color='steelblue', label='Realistic JSON')
ax1.axhline(k1['rate_actual_rps'].values[0]/1000, color='red', ls='--', label=f'Synthetic ceiling ({k1["rate_actual_rps"].values[0]/1000:.0f}k)')
ax1.set_ylabel('Actual throughput (k msg/s)'); ax1.set_title('Kafka Throughput')
ax1.legend(); ax1.grid(axis='y', alpha=0.3)
# latency
ax2.plot(list(k4['rate_target_rps']/1000), list(k4['p99_ms']), 'o-', color='steelblue')
ax2.set_xlabel('Target rate (k rps)'); ax2.set_ylabel('Producer p99 latency (ms)')
ax2.set_title('Producer Latency vs Rate'); ax2.grid(alpha=0.3)
ax2.axhline(100, color='red', ls='--', alpha=0.5, label='100ms SLA')
ax2.legend()
fig.suptitle('Kafka Cluster Capacity (12 partitions, RF=3, acks=1, zstd, 300B)')
fig.savefig(OUT / "eval_kafka_capacity.pdf")
plt.close(fig)
print("saved eval_kafka_capacity.pdf")

# ── Fig 2: Kafka acks + compression at 30k rps ───────────────────────────────
df_k5 = fetch("SELECT acks, rate_actual_rps, p99_ms FROM infra_bench_results WHERE test_id='K5-acks'")
df_k6 = fetch("SELECT notes, rate_actual_rps, p99_ms FROM infra_bench_results WHERE test_id='K6-comp'")
fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4))
ax1.bar(df_k5['acks'].astype(str), df_k5['rate_actual_rps']/1000, color=['steelblue','orange'])
ax1.set_xlabel('acks'); ax1.set_ylabel('Throughput (k rps)'); ax1.set_title('acks=1 vs acks=all @ 30k rps')
ax1.grid(axis='y', alpha=0.3)
comps = [n.split('comp=')[-1].split(' ')[0] if 'comp=' in n else n for n in df_k6['notes']]
ax2.bar(comps, df_k6['rate_actual_rps']/1000, color='steelblue')
ax2.set_xlabel('Compression'); ax2.set_ylabel('Throughput (k rps)'); ax2.set_title('Compression @ 30k rps')
ax2.grid(axis='y', alpha=0.3)
fig.savefig(OUT / "eval_kafka_acks_comp.pdf")
plt.close(fig)
print("saved eval_kafka_acks_comp.pdf")

# ── Fig 3: Spark throughput — no-sink vs with-sink ──────────────────────────
df_ss1 = fetch("SELECT rate_target_rps, throughput_rps FROM infra_bench_results WHERE test_id='SS1-nosink' ORDER BY rate_target_rps")
df_ss2 = fetch("SELECT rate_target_rps, throughput_rps FROM infra_bench_results WHERE test_id='SS2-sink' ORDER BY rate_target_rps")
fig, ax = plt.subplots(figsize=(7, 4))
rates = df_ss1['rate_target_rps'].astype(int)/1000
w = 0.35
x = range(len(rates))
ax.bar([i-w/2 for i in x], df_ss1['throughput_rps']/1000, w, label='No Doris sink', color='steelblue')
ax.bar([i+w/2 for i in x], df_ss2['throughput_rps']/1000, w, label='With Doris sink', color='orange')
ax.set_xticks(list(x)); ax.set_xticklabels([f'{r:.0f}k' for r in rates])
ax.set_xlabel('Target rate (k rps)'); ax.set_ylabel('Processed throughput (k rps)')
ax.set_title('Spark Throughput: No-Sink vs With Doris Sink\n(SS, ε=0.01, K=10, trigger=10s, 21 cores)')
ax.legend(); ax.grid(axis='y', alpha=0.3)
fig.savefig(OUT / "eval_spark_throughput.pdf")
plt.close(fig)
print("saved eval_spark_throughput.pdf")

# ── Fig 4: Spark trigger interval vs latency ─────────────────────────────────
df_ss3 = fetch("SELECT trigger_s, p50_ms, p99_ms FROM infra_bench_results WHERE test_id='SS3-trigger' ORDER BY trigger_s")
fig, ax = plt.subplots(figsize=(7, 4))
ax.plot(df_ss3['trigger_s'], df_ss3['p50_ms']/1000, 'o-', label='p50', color='steelblue')
ax.plot(df_ss3['trigger_s'], df_ss3['p99_ms']/1000, 's--', label='p99', color='orange')
ax.set_xlabel('Trigger interval (s)'); ax.set_ylabel('Spark batch latency (s)')
ax.set_title('Spark Micro-Batch Trigger Interval vs Latency\n(10k rps, medium slice, with Doris sink)')
ax.legend(); ax.grid(alpha=0.3)
fig.savefig(OUT / "eval_spark_trigger.pdf")
plt.close(fig)
print("saved eval_spark_trigger.pdf")

# ── Fig 5: Spark core scaling ────────────────────────────────────────────────
df_ss4 = fetch("SELECT parallelism, rate_actual_rps, throughput_rps FROM infra_bench_results WHERE test_id='SS4-cores' ORDER BY parallelism")
fig, ax = plt.subplots(figsize=(7, 4))
ax.plot(df_ss4['parallelism'], df_ss4['throughput_rps']/1000, 'o-', color='steelblue', lw=2)
ax.set_xlabel('Max cores'); ax.set_ylabel('Processed throughput (k rps)')
ax.set_title('Spark Throughput vs Core Count\n(10k rps, SS ε=0.01, trigger=10s)')
ax.grid(alpha=0.3)
fig.savefig(OUT / "eval_spark_cores.pdf")
plt.close(fig)
print("saved eval_spark_cores.pdf")

print(f"\nAll figures saved to {OUT}/")
