"""
PyFlink DataStream top-K with per-window SpaceSaving state.

Architecture (two-stage):
  Stage 1: fan-out each event to all 30 overlapping windows,
           key by window_end → each window has its own sketch in state.
  Stage 2: on event-time timer (window_end + watermark slack),
           emit top-K and clear state.

True streaming (not micro-batch). Watermark from event_t in the message.
RocksDB state backend for resilience under memory pressure.

Usage:
    # Direct Python execution (for dev / single-node):
    uv run python engines/flink/topk.py --algo ss --epsilon 0.01 --k 10 --run-id flink_ss_001

    # Via flink CLI (full cluster):
    $FLINK_HOME/bin/flink run --python engines/flink/topk.py --parallelism 12 \
        -- --algo ss --epsilon 0.01 --k 10 --run-id flink_ss_001
"""
import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

# PyFlink is at /opt/flink/opt/python/pyflink_extracted
FLINK_HOME = os.environ.get("FLINK_HOME", "/opt/flink")
_py_path = os.path.join(FLINK_HOME, "opt", "python", "pyflink_extracted")
if os.path.isdir(_py_path) and _py_path not in sys.path:
    sys.path.insert(0, _py_path)

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

try:
    from pyflink.common import (
        Configuration, Duration, Types, WatermarkStrategy, Row,
    )
    from pyflink.datastream import StreamExecutionEnvironment
    from pyflink.datastream.connectors.kafka import (
        KafkaSource, KafkaOffsetsInitializer,
    )
    from pyflink.datastream.formats.json import JsonRowDeserializationSchema
    from pyflink.datastream.state import ValueStateDescriptor
    from pyflink.datastream.functions import KeyedProcessFunction
    from pyflink.common.serialization import SimpleStringSchema
except ImportError as e:
    sys.exit(
        f"PyFlink import failed: {e}\n"
        f"Ensure FLINK_HOME=/opt/flink and pyflink is installed.\n"
        f"Tried sys.path: {_py_path}"
    )

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    DORIS_FE, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS,
    get_windows, geo_to_h3, ts_to_dt,
)
from stackie.sketches import make_sketch


class WindowSketchProcess(KeyedProcessFunction):
    """
    Keyed by window_end (long, epoch s).
    State: one sketch per window_end value.
    Timer: fire at (window_end + WATERMARK_S) * 1000 ms → emit top-K, clear state.
    """

    def __init__(self, algo: str, epsilon: float, k: int, run_id: str):
        self.algo = algo
        self.epsilon = epsilon
        self.k = k
        self.run_id = run_id
        self._state = None

    def open(self, runtime_context):
        # Store sketch as pickled bytes
        self._state = runtime_context.get_state(
            ValueStateDescriptor("sketch", Types.PICKLED_BYTE_ARRAY())
        )
        # Max producer emit_t (s) seen for this window — for e2e latency.
        self._emit_state = runtime_context.get_state(
            ValueStateDescriptor("max_emit", Types.DOUBLE())
        )

    def process_element(self, value, ctx):
        yield from []  # PyFlink generator requirement
        # value = (window_end_s: int, cell_id: str, emit_t: float)
        we, cell, et = value

        import pickle
        sk = self._state.value()
        if sk is None:
            sk = make_sketch(self.algo, self.k, self.epsilon)
        else:
            sk = pickle.loads(sk)

        sk.update(cell)
        self._state.update(pickle.dumps(sk))

        prev_et = self._emit_state.value()
        if prev_et is None or et > prev_et:
            self._emit_state.update(et)

        # Register event-time timer for window close
        timer_ts = (we + WATERMARK_S) * 1000  # ms
        ctx.timer_service().register_event_time_timer(timer_ts)

    def on_timer(self, timestamp, ctx):
        # Emit one Row per top-K entry downstream; the flink-doris-connector sink
        # (wired in run() via the Table API) writes them to ufms.topk_cells.
        try:
            import pickle
            raw = self._state.value()
            if raw is None:
                return
            sk = pickle.loads(raw)
            we = timestamp // 1000 - WATERMARK_S
            emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            # e2e latency = sink wall-clock − latest producer ingest time in window
            max_emit = self._emit_state.value()
            now_ms = time.time() * 1000.0
            lat_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit else None
            for rank, (cell, cnt) in enumerate(sk.topk(self.k), 1):
                # field order must match the ROW_NAMED output_type in run()
                yield Row(ts_to_dt(we), "flink", self.algo, self.run_id, rank,
                          cell, int(cnt), emit_dt,
                          float(lat_ms) if lat_ms is not None else None)
        except Exception as e:
            print(f"[flink/on_timer] ERROR ts={timestamp} run={self.run_id}: {e}", flush=True)
        finally:
            self._state.clear()
            self._emit_state.clear()


def run(algo: str, epsilon: float, k: int, run_id: str,
        topic: str, parallelism: int) -> None:
    config = Configuration()
    config.set_string("state.backend", "hashmap")
    config.set_string("state.checkpoints.dir", f"file:///tmp/flink_ckpt/{run_id}")
    config.set_string("execution.checkpointing.interval", "60s")
    # Disable Beam Python state cache (default 1GB/worker = OOM on 32GB nodes)
    config.set_integer("python.state.cache-size", 0)
    config.set_integer("python.fn-execution.bundle.time", 60000)
    config.set_integer("python.fn-execution.bundle.size", 100000)

    env = StreamExecutionEnvironment.get_execution_environment(config)
    env.set_parallelism(parallelism)

    # Distribute common.py and sketches/ to all workers so they can be imported.
    # sketches must be zipped WITH the package directory prefix so
    # "import sketches" resolves (add_python_file on a dir adds its contents,
    # not the dir itself, breaking package imports).
    _repo_root = str(Path(__file__).parent.parent.parent)
    env.add_python_file(os.path.join(_repo_root, "common.py"))

    import zipfile as _zf, tempfile as _tmp
    _sketches_dir = os.path.join(_repo_root, "sketches")
    _zip_fd, _zip_path = _tmp.mkstemp(suffix="_sketches.zip")
    os.close(_zip_fd)
    with _zf.ZipFile(_zip_path, "w") as _z:
        for _fn in os.listdir(_sketches_dir):
            if _fn.endswith(".py"):
                _z.write(os.path.join(_sketches_dir, _fn), f"sketches/{_fn}")
    env.add_python_file(_zip_path)

    kafka_src = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BOOTSTRAP)
        .set_topics(topic)
        .set_group_id(f"topk-flink-{run_id}")
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    # Timestamp extractor: event_t field (epoch s) → epoch ms
    def ts_assigner(event_str: str, prev_ts: int) -> int:
        try:
            d = json.loads(event_str)
            return int(d.get("event_t", 0)) * 1000
        except Exception:
            return prev_ts

    # withIdleness causes the source to emit MAX watermark after 30s of no events,
    # closing all remaining windows after the producer finishes.
    watermark_strategy = (
        WatermarkStrategy
        .for_bounded_out_of_orderness(Duration.of_seconds(WATERMARK_S))
        .with_idleness(Duration.of_seconds(WATERMARK_S))
        .with_timestamp_assigner(ts_assigner)
    )

    raw = env.from_source(kafka_src, watermark_strategy, "kafka-ufms-telemetry")

    # Fan-out: each event → (window_end_s, cell_id, emit_t) for each overlapping window
    def fanout(event_str: str):
        try:
            d = json.loads(event_str)
            t = int(d.get("event_t", 0))
            et = float(d.get("emit_t", 0))   # producer wall-clock ingest time (s)
            cell = geo_to_h3(float(d.get("y", 0)), float(d.get("x", 0)))
            for _, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                yield (we, cell, et)
        except Exception:
            pass

    out_type = Types.ROW_NAMED(
        ["window_end", "engine", "algo", "run_id", "rank",
         "cell_id", "approx_cnt", "emit_t", "latency_ms"],
        [Types.STRING(), Types.STRING(), Types.STRING(), Types.STRING(), Types.INT(),
         Types.STRING(), Types.LONG(), Types.STRING(), Types.DOUBLE()],
    )
    rows = (
        raw
        .flat_map(fanout, output_type=Types.TUPLE([Types.LONG(), Types.STRING(), Types.DOUBLE()]))
        .key_by(lambda x: x[0])
        .process(WindowSketchProcess(algo, epsilon, k, run_id), output_type=out_type)
    )

    # Sink: native flink-doris-connector via the Table API (not the stream_load HTTP
    # helper). Commits on checkpoint (execution.checkpointing.interval set above).
    from pyflink.table import StreamTableEnvironment
    t_env = StreamTableEnvironment.create(env)
    t_env.execute_sql(f"""
        CREATE TABLE doris_topk (
            window_end STRING, engine STRING, algo STRING, run_id STRING, `rank` INT,
            cell_id STRING, approx_cnt BIGINT, emit_t STRING, latency_ms DOUBLE
        ) WITH (
            'connector' = 'doris',
            'fenodes' = '{DORIS_FE}:{DORIS_HTTP_PORT}',
            'table.identifier' = 'ufms.topk_cells',
            'username' = '{DORIS_USER}',
            'password' = '{DORIS_PASS}',
            'sink.label-prefix' = 'topk_flink_{run_id}',
            'sink.properties.format' = 'json',
            'sink.properties.read_json_by_line' = 'true'
        )
    """)
    print(f"[flink/{algo}] run_id={run_id} parallelism={parallelism} — executing")
    t_env.from_data_stream(rows).execute_insert("doris_topk").wait()


def main():
    ap = argparse.ArgumentParser(description="PyFlink top-K streaming job")
    ap.add_argument("--algo", default="ss", choices=["ss", "mg", "cms", "lc", "exact"])
    ap.add_argument("--epsilon", type=float, default=0.01)
    ap.add_argument("--k", type=int, default=K)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--parallelism", type=int, default=12)
    args = ap.parse_args()

    run(args.algo, args.epsilon, args.k, args.run_id, args.topic, args.parallelism)


if __name__ == "__main__":
    main()
