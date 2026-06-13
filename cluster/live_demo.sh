#!/usr/bin/env bash
# Real-time demo orchestrator: Kafka -> Spark -> Doris -> Grafana.
#
#   ./cluster/live_demo.sh start   # launch spark live job + looping producer
#   ./cluster/live_demo.sh stop    # stop both
#   ./cluster/live_demo.sh status  # pids + last log lines + fresh row check
#
# Producer replays data/medium in realtime (PRODUCER_REALTIME=1 => event_t =
# wall-clock) and loops forever so the stream never ends. Spark live_demo.py
# aggregates every 5 s into ufms.live_cells / live_metrics; Grafana dashboard
# "HCMC Bus GPS - Real-Time" auto-refreshes off those tables.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="$ROOT/.venv/bin/python"
LOG="$ROOT/result/live"; mkdir -p "$LOG"
SPARK_PID="$LOG/spark.pid"; PROD_PID="$LOG/producer.pid"
RATE="${RATE:-3000}"; TRIGGER="${TRIGGER:-5}"
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"   # time-sorted replay source
SPARK_HOME="${SPARK_HOME:-/opt/spark}"

start() {
  # producer loop (background) ------------------------------------------------
  if [[ -f "$PROD_PID" ]] && kill -0 "$(cat "$PROD_PID")" 2>/dev/null; then
    echo "producer already running ($(cat "$PROD_PID"))"
  else
    nohup bash -c "
      while true; do
        PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE
        echo '[loop] producer cycle done, restarting' >&2
      done
    " >"$LOG/producer.log" 2>&1 &
    echo $! >"$PROD_PID"
    echo "producer started pid=$(cat "$PROD_PID") rate=$RATE rps (ordered replay of $ORDERED_DIR)"
  fi

  # spark live job (background) -----------------------------------------------
  if [[ -f "$SPARK_PID" ]] && kill -0 "$(cat "$SPARK_PID")" 2>/dev/null; then
    echo "spark live job already running ($(cat "$SPARK_PID"))"
  else
    # fresh checkpoint each start: consume from latest, no backlog replay
    rm -rf /tmp/checkpoints/live_demo
    nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
      "$SPARK_HOME/bin/spark-submit" \
      --master spark://stackie1:7077 \
      --conf spark.sql.shuffle.partitions=12 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
      engines/spark/live_demo.py --trigger-s "$TRIGGER" \
      >"$LOG/spark.log" 2>&1 &
    echo $! >"$SPARK_PID"
    echo "spark live job started pid=$(cat "$SPARK_PID") trigger=${TRIGGER}s"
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
c=pymysql.connect(host='stackie1',port=9030,user='root',password='Stackie@DATN253',database='ufms')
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
    --server.address 0.0.0.0 --server.port 8501 --server.headless true \
    >"$LOG/streamlit.log" 2>&1 &
  echo $! >"$LOG/streamlit.pid"
  echo "streamlit started pid=$(cat "$LOG/streamlit.pid") -> http://stackie1:8501"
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
