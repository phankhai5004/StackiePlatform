#!/usr/bin/env bash
# Laptop-local twin of cluster/live_demo.sh: the top-K busy-H3 live demo with NO
# cluster and no VPN.
#
#   ./cluster/local_demo.sh setup        # mysql-server + ufms schema + user  (sudo)
#   ./cluster/local_demo.sh kafka-start  # single-broker KRaft from ~/kafka
#   ./cluster/local_demo.sh topic        # create ufms.telemetry (12 partitions, RF 1)
#   ./cluster/local_demo.sh data         # build data/medium_sorted from the local DuckDB
#   ./cluster/local_demo.sh start        # spark live job + looping producer + prune loop
#   ./cluster/local_demo.sh status|stop|restart
#   ./cluster/local_demo.sh streamlit    # dashboard on http://localhost:8501
#
# Everything runs on this machine: Kafka 4.x from ~/kafka, Spark 3.5.8 from ~/spark in
# local[N] mode, a local MySQL standing in for Doris (same wire protocol, so the
# dashboard SQL is unchanged), and the replay slice cut from the local ingest DuckDB.
# The jobs themselves (engines/spark/live_demo.py, engines/producer/producer.py,
# dashboard/live_app.py) are the cluster ones, unmodified -- only env differs.
set -uo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="$ROOT/.venv/bin/python"
LOG="$ROOT/result/live_local"; mkdir -p "$LOG"
SPARK_PID="$LOG/spark.pid"; PROD_PID="$LOG/producer.pid"; PRUNE_PID="$LOG/prune.pid"

# ── local stack wiring (all overridable) ─────────────────────────────────────
SPARK_HOME="${SPARK_HOME:-$HOME/spark}"
KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
SPARK_MASTER="${SPARK_MASTER:-local[4]}"
# Explicit --jars out of the local ivy cache instead of --packages: the cache is
# complete for the runtime classpath, while a --packages resolve still reaches out for
# a compile-only annotation jar (jsr305 3.0.0) that is not cached and fails the submit.
IVY_JARS="$HOME/.ivy2/jars"
SPARK_JARS="${SPARK_JARS:-$IVY_JARS/org.apache.spark_spark-sql-kafka-0-10_2.12-3.5.8.jar,$IVY_JARS/org.apache.spark_spark-token-provider-kafka-0-10_2.12-3.5.8.jar,$IVY_JARS/org.apache.kafka_kafka-clients-3.4.1.jar,$IVY_JARS/org.apache.commons_commons-pool2-2.11.1.jar,$IVY_JARS/com.mysql_mysql-connector-j-9.7.0.jar}"
DRIVER_MEM="${DRIVER_MEM:-4g}"
SHUFFLE_PARTS="${SHUFFLE_PARTS:-4}"

# stackie.common reads these; unset == cluster defaults
export KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
export KAFKA_TOPIC="${KAFKA_TOPIC:-ufms.telemetry}"
export SINK_BACKEND=mysql
export DORIS_FE="${DORIS_FE:-127.0.0.1}"
export DORIS_MYSQL_PORT="${DORIS_MYSQL_PORT:-3306}"
export DORIS_DB="${DORIS_DB:-ufms}"
export DORIS_USER="${DORIS_USER:-stackie}"
export DORIS_PASS="${DORIS_PASS:-Stackie@DATN253}"
# dashboard/live_app.py host/port overrides
export DORIS_HOST="$DORIS_FE"
export DORIS_PORT="$DORIS_MYSQL_PORT"

RATE="${RATE:-3000}"           # producer events/s; the dashboard colour scale is sized for 3000
TRIGGER="${TRIGGER:-5}"        # spark micro-batch seconds
PARTITIONS="${PARTITIONS:-12}" # kafka topic partitions, same as the cluster
RETENTION_MIN="${RETENTION_MIN:-60}"   # prune live_* rows older than this
PRUNE_EVERY_S="${PRUNE_EVERY_S:-300}"
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"
DUCKDB="${DUCKDB:-/home/khai/Desktop/DATN/ufms.duckdb}"
STREAMLIT_PORT="${STREAMLIT_PORT:-8501}"
CHECKPOINT_DIR="${CHECKPOINT_DIR:-/tmp/checkpoints-$(id -un)/live_demo_local}"
MAX_LOG_MB="${MAX_LOG_MB:-200}"

my() { mysql -h "$DORIS_FE" -P "$DORIS_MYSQL_PORT" -u "$DORIS_USER" -p"$DORIS_PASS" "$@"; }
port_open() { timeout 2 bash -c "cat </dev/null >/dev/tcp/$1/$2" 2>/dev/null; }

# ── setup: mysql server + schema ─────────────────────────────────────────────
setup() {
  if ! command -v mysqld >/dev/null 2>&1 && [[ ! -x /usr/sbin/mysqld ]]; then
    echo "[setup] installing mysql-server (sudo) ..."
    sudo apt-get update -qq && sudo apt-get install -y mysql-server || return 1
  fi
  sudo systemctl start mysql || return 1
  echo "[setup] applying demo/local/schema_mysql.sql ..."
  sudo mysql < demo/local/schema_mysql.sql || return 1
  sudo mysql -e "
    CREATE USER IF NOT EXISTS '$DORIS_USER'@'%' IDENTIFIED BY '$DORIS_PASS';
    ALTER USER '$DORIS_USER'@'%' IDENTIFIED BY '$DORIS_PASS';
    GRANT ALL PRIVILEGES ON $DORIS_DB.* TO '$DORIS_USER'@'%';
    FLUSH PRIVILEGES;" || return 1
  my -e "SHOW TABLES FROM $DORIS_DB" && echo "[setup] ok: $DORIS_USER@$DORIS_FE:$DORIS_MYSQL_PORT/$DORIS_DB"
}

# ── kafka ────────────────────────────────────────────────────────────────────
kafka_start() {
  if port_open localhost 9092; then echo "kafka already listening on 9092"; return; fi
  # setsid, not `-daemon`: -daemon still leaves the broker in the launching shell's
  # process group, so closing that terminal (or a tool session tearing down) kills it.
  setsid nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_HOME/config/server.properties" \
    >"$LOG/kafka.log" 2>&1 </dev/null &
  echo $! >"$LOG/kafka.pid"
  for _ in $(seq 1 30); do
    port_open localhost 9092 && { echo "kafka up on localhost:9092 pid=$(cat "$LOG/kafka.pid")"; return; }
    sleep 2
  done
  echo "kafka did not come up; see $LOG/kafka.log"; return 1
}
kafka_stop() {
  "$KAFKA_HOME/bin/kafka-server-stop.sh" 2>/dev/null
  rm -f "$LOG/kafka.pid"
  echo "kafka stopped."
}

topic() {
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create --if-not-exists --topic "$KAFKA_TOPIC" \
    --partitions "$PARTITIONS" --replication-factor 1
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --describe --topic "$KAFKA_TOPIC" | head -3
}

# ── replay data ──────────────────────────────────────────────────────────────
data() {
  if [[ -f "$ORDERED_DIR/manifest.json" ]]; then
    echo "slice present: $ORDERED_DIR ($(ls "$ORDERED_DIR"/part-*.csv 2>/dev/null | wc -l) chunks)"
    return
  fi
  "$PY" bench/extract_local_slice.py --db "$DUCKDB" --out "$ORDERED_DIR"
}

# ── pipeline ─────────────────────────────────────────────────────────────────
# A pidfile whose pid is gone but whose job is still running means an earlier start
# was orphaned (terminal closed, session torn down). Reap those before relaunching so
# the demo never ends up with two producers feeding the same topic.
reap_orphans() {
  local f pat
  for f_pat in "$PROD_PID|[e]ngines/producer/producer.py" \
               "$SPARK_PID|[e]ngines/spark/live_demo.py" \
               "$PRUNE_PID|[D]ELETE FROM live_cells"; do
    f="${f_pat%%|*}"; pat="${f_pat##*|}"
    [[ -f "$f" ]] && kill -0 "$(cat "$f")" 2>/dev/null && continue   # still ours, leave it
    pgrep -f "$pat" >/dev/null 2>&1 || continue
    echo "reaping orphaned $(basename "${f%.pid}") from an earlier run"
    pkill -f "$pat" 2>/dev/null
    rm -f "$f"
  done
}

start() {
  [[ -f "$ORDERED_DIR/manifest.json" ]] || { echo "no replay slice; run '$0 data' first"; return 1; }
  port_open localhost 9092 || kafka_start || return 1
  port_open "$DORIS_FE" "$DORIS_MYSQL_PORT" || { echo "mysql not listening; run '$0 setup'"; return 1; }
  reap_orphans

  # producer loop -------------------------------------------------------------
  if [[ -f "$PROD_PID" ]] && kill -0 "$(cat "$PROD_PID")" 2>/dev/null; then
    echo "producer already running ($(cat "$PROD_PID"))"
  else
    : >"$LOG/producer.log"
    setsid nohup bash -c "
      while true; do
        PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE
        echo '[loop] producer cycle done, restarting' >&2
        if (( \$(stat -c%s '$LOG/producer.log' 2>/dev/null || echo 0) > $((MAX_LOG_MB * 1024 * 1024)) )); then
          : >'$LOG/producer.log'
        fi
      done
    " >>"$LOG/producer.log" 2>&1 &
    echo $! >"$PROD_PID"
    echo "producer started pid=$(cat "$PROD_PID") rate=$RATE rps (ordered replay of $ORDERED_DIR)"
  fi

  # spark live job ------------------------------------------------------------
  if [[ -f "$SPARK_PID" ]] && kill -0 "$(cat "$SPARK_PID")" 2>/dev/null; then
    echo "spark live job already running ($(cat "$SPARK_PID"))"
  else
    rm -rf "$CHECKPOINT_DIR"; mkdir -p "$CHECKPOINT_DIR"   # start from latest offsets
    setsid nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
      "$SPARK_HOME/bin/spark-submit" \
      --master "$SPARK_MASTER" \
      --jars "$SPARK_JARS" \
      --driver-memory "$DRIVER_MEM" \
      --conf spark.sql.shuffle.partitions="$SHUFFLE_PARTS" \
      engines/spark/live_demo.py --trigger-s "$TRIGGER" --checkpoint-dir "$CHECKPOINT_DIR" \
      >"$LOG/spark.log" 2>&1 &
    echo $! >"$SPARK_PID"
    echo "spark live job started pid=$(cat "$SPARK_PID") trigger=${TRIGGER}s master=$SPARK_MASTER"
  fi

  # retention prune loop ------------------------------------------------------
  if [[ -f "$PRUNE_PID" ]] && kill -0 "$(cat "$PRUNE_PID")" 2>/dev/null; then
    echo "prune loop already running ($(cat "$PRUNE_PID"))"
  else
    setsid nohup bash -c "
      while true; do
        sleep $PRUNE_EVERY_S
        mysql -h '$DORIS_FE' -P '$DORIS_MYSQL_PORT' -u '$DORIS_USER' -p'$DORIS_PASS' '$DORIS_DB' -e \"
          DELETE FROM live_cells   WHERE ts < NOW() - INTERVAL $RETENTION_MIN MINUTE;
          DELETE FROM live_metrics WHERE ts < NOW() - INTERVAL $RETENTION_MIN MINUTE;\"
      done
    " >"$LOG/prune.log" 2>&1 &
    echo $! >"$PRUNE_PID"
    echo "prune loop started pid=$(cat "$PRUNE_PID") (keep ${RETENTION_MIN}m, every ${PRUNE_EVERY_S}s)"
  fi
  echo "logs: $LOG/{spark,producer,prune}.log"
}

stop() {
  for f in "$SPARK_PID" "$PROD_PID" "$PRUNE_PID"; do
    [[ -f "$f" ]] || continue
    pid="$(cat "$f")"
    pkill -P "$pid" 2>/dev/null      # wrapper children first
    kill "$pid" 2>/dev/null && echo "stopped pid=$pid"
    rm -f "$f"
  done
  # spark-submit child JVM; bracket trick so this script's own cmdline never matches
  pkill -f "[e]ngines/spark/live_demo.py" 2>/dev/null
  echo "stopped."
}

status() {
  port_open localhost 9092 && echo "== kafka  UP   localhost:9092 ==" || echo "== kafka  DOWN (run '$0 kafka-start') =="
  port_open "$DORIS_FE" "$DORIS_MYSQL_PORT" \
    && echo "== mysql  UP   $DORIS_FE:$DORIS_MYSQL_PORT ==" \
    || echo "== mysql  DOWN (sudo systemctl start mysql) =="
  echo
  for name in spark producer prune; do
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
  my "$DORIS_DB" -e "
    SELECT COUNT(*) AS cells_60s, MAX(ts) AS latest FROM live_cells
      WHERE ts >= NOW() - INTERVAL 60 SECOND;
    SELECT ts, events, active_vehicles, ingest_lag_ms FROM live_metrics
      ORDER BY ts DESC LIMIT 3;"
}

streamlit_up() {
  if [[ -f "$LOG/streamlit.pid" ]] && kill -0 "$(cat "$LOG/streamlit.pid")" 2>/dev/null; then
    echo "streamlit already running ($(cat "$LOG/streamlit.pid"))"; return
  fi
  # An orphan holding 8501 is NOT adoptable: if it was launched from a plain shell it
  # has no DORIS_* env and the dashboard silently points at the cluster FE instead of
  # the local MySQL ("No live data yet" while the pipeline is healthy). Kill, relaunch.
  if pgrep -f "[s]treamlit run dashboard/live_app.py" >/dev/null 2>&1; then
    echo "killing an orphaned streamlit (may lack the local env)"
    pkill -f "[s]treamlit run dashboard/live_app.py" 2>/dev/null
    sleep 2
  fi
  setsid nohup "$ROOT/.venv/bin/streamlit" run dashboard/live_app.py \
    --server.address 0.0.0.0 --server.port "$STREAMLIT_PORT" --server.headless true \
    >"$LOG/streamlit.log" 2>&1 &
  echo $! >"$LOG/streamlit.pid"
  echo "streamlit started pid=$(cat "$LOG/streamlit.pid") -> http://localhost:$STREAMLIT_PORT"
}
streamlit_down() {
  [[ -f "$LOG/streamlit.pid" ]] && { kill "$(cat "$LOG/streamlit.pid")" 2>/dev/null; rm -f "$LOG/streamlit.pid"; }
  pkill -f "[s]treamlit run dashboard/live_app.py" 2>/dev/null
  echo "streamlit stopped."
}

case "${1:-}" in
  setup) setup ;;
  kafka-start) kafka_start ;;
  kafka-stop) kafka_stop ;;
  topic) topic ;;
  data) data ;;
  start) start ;;
  stop) stop ;;
  restart) stop; sleep 2; start ;;
  status) status ;;
  streamlit) streamlit_up ;;
  streamlit-stop) streamlit_down ;;
  *) echo "usage: $0 {setup|kafka-start|kafka-stop|topic|data|start|stop|restart|status|streamlit|streamlit-stop}"; exit 1 ;;
esac
