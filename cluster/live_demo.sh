#!/usr/bin/env bash
# Real-time demo orchestrator: Kafka -> Spark -> Doris -> Streamlit.
#
#   ./cluster/live_demo.sh start      # launch spark live job + looping producer
#   ./cluster/live_demo.sh stop       # stop both
#   ./cluster/live_demo.sh status     # pids + last log lines + fresh row check
#   ./cluster/live_demo.sh streamlit  # serve the H3 hexagon dashboard
#
# Producer replays data/medium_sorted in realtime (PRODUCER_REALTIME=1 => event_t =
# wall-clock) and loops forever so the stream never ends. Spark live_demo.py
# aggregates every 5 s into ufms.live_cells / live_metrics; dashboard/live_app.py
# renders those as true H3 hexagons and refreshes itself every 5 s.
#
# On bd the pipeline runs from bd-2 (it holds the data/ symlink) and the dashboard
# from bd-6 (http://10.1.11.10:8501, next to Metabase). Both need the tables from
# doris/create_tables.sql to exist first.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="$ROOT/.venv/bin/python"
LOG="$ROOT/result/live"; mkdir -p "$LOG"
SPARK_PID="$LOG/spark.pid"; PROD_PID="$LOG/producer.pid"
RATE="${RATE:-3000}"; TRIGGER="${TRIGGER:-5}"
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"   # time-sorted replay source
# bd installs under /home/hpcc/stackie; the retired stackie nodes used /opt. Address
# the bd master by IP: a reboot wipes /etc/hosts, so the stackie1 alias can be gone.
if [[ -d /home/hpcc/stackie/spark ]]; then
  SPARK_HOME="${SPARK_HOME:-/home/hpcc/stackie/spark}"
  SPARK_MASTER="${SPARK_MASTER:-spark://10.1.11.6:7077}"
else
  SPARK_HOME="${SPARK_HOME:-/opt/spark}"
  SPARK_MASTER="${SPARK_MASTER:-spark://stackie1:7077}"
fi
# bd is a shared platform running its own spark workers on the same nodes: cap the
# demo instead of taking all 24 cores.
CORES="${CORES:-8}"; EXEC_MEM="${EXEC_MEM:-3g}"
MAX_LOG_MB="${MAX_LOG_MB:-200}"
STREAMLIT_PORT="${STREAMLIT_PORT:-8501}"
# user-scoped: /tmp/checkpoints on bd belongs to root from the platform benchmark
# runs, and the demo runs as hpcc
CHECKPOINT_DIR="${CHECKPOINT_DIR:-/tmp/checkpoints-$(id -un)/live_demo}"

start() {
  # producer loop (background) ------------------------------------------------
  if [[ -f "$PROD_PID" ]] && kill -0 "$(cat "$PROD_PID")" 2>/dev/null; then
    echo "producer already running ($(cat "$PROD_PID"))"
  else
    : >"$LOG/producer.log"          # fresh log, then append so truncation works
    nohup bash -c "
      while true; do
        PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE
        echo '[loop] producer cycle done, restarting' >&2
        # the loop never ends and tqdm writes every cycle: keep the log bounded
        if (( \$(stat -c%s '$LOG/producer.log' 2>/dev/null || echo 0) > $((MAX_LOG_MB * 1024 * 1024)) )); then
          : >'$LOG/producer.log'
        fi
      done
    " >>"$LOG/producer.log" 2>&1 &
    echo $! >"$PROD_PID"
    echo "producer started pid=$(cat "$PROD_PID") rate=$RATE rps (ordered replay of $ORDERED_DIR)"
  fi

  # spark live job (background) -----------------------------------------------
  if [[ -f "$SPARK_PID" ]] && kill -0 "$(cat "$SPARK_PID")" 2>/dev/null; then
    echo "spark live job already running ($(cat "$SPARK_PID"))"
  else
    # fresh checkpoint each start: consume from latest, no backlog replay
    rm -rf "$CHECKPOINT_DIR"; mkdir -p "$CHECKPOINT_DIR"
    # bd ships the kafka connector in $SPARK_HOME/jars (3.5.8, matching the runtime);
    # only fall back to a Maven fetch when it is missing
    pkg_args=()
    if ! compgen -G "$SPARK_HOME/jars/spark-sql-kafka-0-10_*.jar" >/dev/null; then
      pkg_args=(--packages "${SPARK_PACKAGES:-org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0}")
    fi
    nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
      "$SPARK_HOME/bin/spark-submit" \
      --master "$SPARK_MASTER" \
      --conf spark.sql.shuffle.partitions=12 \
      --total-executor-cores "$CORES" --executor-memory "$EXEC_MEM" \
      "${pkg_args[@]}" \
      engines/spark/live_demo.py --trigger-s "$TRIGGER" --checkpoint-dir "$CHECKPOINT_DIR" \
      >"$LOG/spark.log" 2>&1 &
    echo $! >"$SPARK_PID"
    echo "spark live job started pid=$(cat "$SPARK_PID") trigger=${TRIGGER}s master=$SPARK_MASTER cores=$CORES"
  fi
  echo "logs: $LOG/{spark,producer}.log"
}

stop() {
  for f in "$SPARK_PID" "$PROD_PID"; do
    [[ -f "$f" ]] || continue
    pid="$(cat "$f")"
    # kill process group (producer wrapper spawns children)
    pkill -P "$pid" 2>/dev/null
    kill "$pid" 2>/dev/null && echo "stopped pid=$pid"
    rm -f "$f"
  done
  # spark-submit child JVM
  pkill -f "engines/spark/live_demo.py" 2>/dev/null
  echo "stopped."
}

status() {
  for name in spark producer; do
    f="$LOG/$name.pid"
    if [[ -f "$f" ]] && kill -0 "$(cat "$f")" 2>/dev/null; then
      echo "== $name RUNNING pid=$(cat "$f") =="
    else
      echo "== $name STOPPED =="
    fi
    tail -n 3 "$LOG/$name.log" 2>/dev/null
    echo
  done
  echo "== fresh rows (last 60s) =="
  "$PY" - <<'EOF'
import pymysql
from stackie.common import (DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
                            DORIS_DB)
c=pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                  password=DORIS_PASS, database=DORIS_DB)
cur=c.cursor()
cur.execute("SELECT COUNT(*), MAX(ts) FROM live_cells WHERE ts>=NOW()-INTERVAL 60 SECOND")
print("live_cells:", cur.fetchone())
cur.execute("SELECT ts, events, active_vehicles, ingest_lag_ms FROM live_metrics ORDER BY ts DESC LIMIT 3")
for r in cur.fetchall(): print("  ", r)
c.close()
EOF
}

streamlit_up() {
  if [[ -f "$LOG/streamlit.pid" ]] && kill -0 "$(cat "$LOG/streamlit.pid")" 2>/dev/null; then
    echo "streamlit already running ($(cat "$LOG/streamlit.pid"))"; return
  fi
  nohup "$ROOT/.venv/bin/streamlit" run dashboard/live_app.py \
    --server.address 0.0.0.0 --server.port "$STREAMLIT_PORT" --server.headless true \
    >"$LOG/streamlit.log" 2>&1 &
  echo $! >"$LOG/streamlit.pid"
  host="${STREAMLIT_HOST:-$(hostname -I 2>/dev/null | awk '{print $1}')}"
  echo "streamlit started pid=$(cat "$LOG/streamlit.pid") -> http://${host:-localhost}:$STREAMLIT_PORT"
}
streamlit_down() {
  [[ -f "$LOG/streamlit.pid" ]] && { kill "$(cat "$LOG/streamlit.pid")" 2>/dev/null; rm -f "$LOG/streamlit.pid"; }
  pkill -f "streamlit run dashboard/live_app.py" 2>/dev/null
  echo "streamlit stopped."
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  status) status ;;
  restart) stop; sleep 2; start ;;
  streamlit) streamlit_up ;;
  streamlit-stop) streamlit_down ;;
  *) echo "usage: $0 {start|stop|status|restart|streamlit|streamlit-stop}"; exit 1 ;;
esac
