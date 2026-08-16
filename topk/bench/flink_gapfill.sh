#!/bin/bash
# Fill Flink S2 accuracy reps toward a uniform target n per algo.
# Strategy (from checkpoint hard-won lessons): one algo per FRESH Flink cluster,
# max 3 reps per cluster (safe zone before TM memory accumulation degrades runs).
# cms excluded (per-window counter table OOMs TM heap). Doris must be up + swap off.
set -u
cd "$(dirname "$0")/.."
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_HOME=/opt/spark \
       KAFKA_HOME=/opt/kafka FLINK_HOME=/opt/flink

TARGET="${TARGET:-10}"
ALGOS="${ALGOS:-exact ss mg lc}"
BATCH=3
LOG=/tmp/flink_gapfill.log

say(){ echo "[gapfill $(date +%H:%M:%S)] $*" | tee -a "$LOG"; }

count_algo(){  # echo current rep count for $1
  uv run python - "$1" <<'PY'
import sys,pymysql
c=pymysql.connect(host='stackie1',port=9030,user='root',password='Stackie@DATN253')
cur=c.cursor()
cur.execute("SELECT COUNT(*) FROM ufms.bench_results WHERE engine='flink' "
            "AND algo=%s AND window_size_s=300 AND epsilon=0.01 "
            "AND precision_at_k IS NOT NULL", (sys.argv[1],))
print(cur.fetchone()[0])
PY
}

restart_flink(){
  ssh stackie1 "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1
  sleep 4
  ssh stackie1 "export JAVA_HOME=$JAVA_HOME; $FLINK_HOME/bin/start-cluster.sh" >/dev/null 2>&1
  for i in $(seq 1 18); do
    n=$(curl -s stackie1:8081/taskmanagers 2>/dev/null | grep -o '"id"' | wc -l)
    [ "$n" -ge 3 ] && { say "flink cluster up ($n TMs)"; return 0; }
    sleep 5
  done
  say "WARN flink cluster only $n TMs after 90s"; return 0
}

doris_ok(){
  a=$(uv run python -c "
import pymysql
try:
  c=pymysql.connect(host='stackie1',port=9030,user='root',password='Stackie@DATN253')
  cur=c.cursor(); cur.execute('SHOW BACKENDS'); cols=[d[0] for d in cur.description]; ai=cols.index('Alive')
  print(sum(1 for r in cur.fetchall() if str(r[ai]).lower()=='true'))
except Exception: print(0)" 2>/dev/null)
  [ "$a" = "2" ]
}

say "START target=$TARGET algos=[$ALGOS]"
for algo in $ALGOS; do
  cur=$(count_algo "$algo")
  say "algo=$algo current=$cur target=$TARGET"
  attempt=0
  while [ "$cur" -lt "$TARGET" ] && [ "$attempt" -lt 6 ]; do
    attempt=$((attempt+1))
    need=$((TARGET-cur)); n=$BATCH; [ "$need" -lt "$BATCH" ] && n=$need
    if ! doris_ok; then say "ABORT: Doris BE not both-alive"; exit 2; fi
    restart_flink
    say "algo=$algo batch attempt#$attempt: running $n reps (have $cur)"
    FLINK_GAP_ALGOS="$algo" bash bench/run.sh --sweep flinkgap --runs "$n" >>"$LOG" 2>&1
    new=$(count_algo "$algo")
    say "algo=$algo after batch: $cur -> $new"
    if [ "$new" -le "$cur" ]; then say "WARN no progress on $algo (likely run failure); retrying"; fi
    cur=$new
  done
  say "algo=$algo FINAL=$cur"
done
say "ALL DONE"
