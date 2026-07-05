"""
Parameterised PyFlink Table-API sink: Kafka -> Flink -> {Doris, Iceberg}. The Flink
counterpart of engines/spark/lakehouse_sink.py for the platform benchmark. Pure
Table/SQL pipeline; each sink is a SQL DDL + a single windowed INSERT.

  --sink doris    -> ufms.platform_cells_speed       (flink-doris-connector)
  --sink iceberg  -> ice.ufms.platform_cells_flink   (Iceberg REST catalog -> Gravitino)

Scope: Doris + Iceberg only. Delta + Hudi were dropped — neither commits to RustFS
through Flink (Hudi's commit protocol never completes on RustFS S3; Delta-Flink needs
a built assembly and does not terminate a bounded write).

Connector jars come from /opt/flink/lib (cluster/stage_lakehouse.sh). Run:

    $FLINK_HOME/bin/flink run --python engines/flink/lakehouse_sink.py \
        -- --sink iceberg --once --window-s 30
"""
import argparse
import os
import sys
from pathlib import Path

FLINK_HOME = os.environ.get("FLINK_HOME", "/opt/flink")
_py_path = os.path.join(FLINK_HOME, "opt", "python", "pyflink_extracted")
if os.path.isdir(_py_path) and _py_path not in sys.path:
    sys.path.insert(0, _py_path)

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from pyflink.table import EnvironmentSettings, TableEnvironment

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, WINDOW_SIZE_S,
    DORIS_FE, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS,
)

S3_BUCKET = "stackie"
S3_ENDPOINT = "http://stackie1:9000"

# Pure-SQL ~500 m grid pseudo-cell. The Spark leg uses real H3 res-8; PyFlink would
# need a Beam/pemja python UDF for H3 (the path the thesis found unsustainable), so
# the Flink leg approximates the cell in SQL. Disclose this asymmetry in results.
CELL_SQL = ("CONCAT(CAST(CAST(FLOOR(y * 200) AS BIGINT) AS STRING), '_', "
            "CAST(CAST(FLOOR(x * 200) AS BIGINT) AS STRING))")

# shared sink column list
COLS = ("window_end TIMESTAMP(3), cell_id STRING, cnt BIGINT, "
        "n_vehicles BIGINT, avg_speed DOUBLE, emit_t TIMESTAMP(3)")


def _kafka_ddl(topic: str, once: bool) -> str:
    bounded = "'scan.bounded.mode' = 'latest-offset'," if once else ""
    start = "earliest-offset" if once else "latest-offset"
    return f"""
    CREATE TABLE kafka_src (
        event_t BIGINT, x DOUBLE, y DOUBLE, vehicle STRING,
        speed DOUBLE, emit_t DOUBLE,
        ts AS TO_TIMESTAMP_LTZ(event_t, 0),
        WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
    ) WITH (
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
        'properties.group.id' = 'lakehouse-flink',
        'scan.startup.mode' = '{start}',
        {bounded}
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
    """


def _sink_ddl(sink: str, raw: bool = False) -> str:
    cols = RAW_COLS if raw else COLS
    tid = "ufms.platform_raw_speed" if raw else "ufms.platform_cells_speed"
    if sink == "doris":
        return f"""
        CREATE TABLE sink_t ({cols}) WITH (
            'connector' = 'doris',
            'fenodes' = '{DORIS_FE}:{DORIS_HTTP_PORT}',
            'table.identifier' = '{tid}',
            'username' = '{DORIS_USER}',
            'password' = '{DORIS_PASS}',
            'sink.label-prefix' = 'flink_lh',
            'sink.properties.format' = 'json',
            'sink.properties.read_json_by_line' = 'true'
        )"""
    raise ValueError(sink)  # iceberg handled via its catalog in run()


def _iceberg_catalog_ddl() -> str:
    return f"""
    CREATE CATALOG ice WITH (
        'type' = 'iceberg',
        'catalog-type' = 'rest',
        'uri' = 'http://stackie1:9181/iceberg/',
        'io-impl' = 'org.apache.iceberg.aws.s3.S3FileIO',
        's3.endpoint' = '{S3_ENDPOINT}',
        's3.path-style-access' = 'true',
        's3.access-key-id' = 'stackie',
        's3.secret-access-key' = '{DORIS_PASS}'
    )
    """


# Legacy group-window (fires on watermark in streaming; the bounded --once source
# emits MAX_WATERMARK at end-of-input so all windows close and the job finishes).
SELECT_TMPL = """
SELECT
    CAST(TUMBLE_END(ts, INTERVAL '{w}' SECOND) AS TIMESTAMP(3))  AS window_end,
    {cell}                                           AS cell_id,
    COUNT(*)                                         AS cnt,
    COUNT(DISTINCT vehicle)                          AS n_vehicles,
    AVG(speed)                                       AS avg_speed,
    CAST(TO_TIMESTAMP_LTZ(CAST(MAX(emit_t) * 1000 AS BIGINT), 3) AS TIMESTAMP(3)) AS emit_t
FROM kafka_src
GROUP BY TUMBLE(ts, INTERVAL '{w}' SECOND), {cell}
"""


# raw pass-through: no window / no aggregation, just the parsed events + emit_t.
RAW_COLS = ("vehicle STRING, event_t BIGINT, speed DOUBLE, x DOUBLE, y DOUBLE, "
            "emit_t TIMESTAMP(3)")
RAW_SELECT = ("SELECT vehicle, CAST(event_t AS BIGINT) AS event_t, speed, x, y, "
              "CAST(TO_TIMESTAMP_LTZ(CAST(emit_t * 1000 AS BIGINT), 3) AS TIMESTAMP(3)) AS emit_t "
              "FROM kafka_src")


def run(sink: str, window_s: int, once: bool, topic: str, codec: str = "zstd",
        table: str = "", raw: bool = False) -> None:
    # fresh table names sidestep the bloated ice.ufms.platform_cells_flink
    default_ice = "ice.ufms.platform_raw_flink" if raw else "ice.ufms.platform_cells_flink"
    ice_tbl = ("ice.ufms." + table) if (table and "." not in table) else (table or default_ice)
    # Doris + Iceberg sinks commit on checkpoint; the bounded --once source ends, a
    # final checkpoint commits, and the job finishes.
    settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(settings)
    t_env.get_config().set("parallelism.default", "4")
    t_env.get_config().set("execution.checkpointing.interval", "5 s")
    t_env.get_config().set("execution.checkpointing.mode", "EXACTLY_ONCE")
    # JobManager (in-heap) checkpoint storage: reliable for these small jobs and avoids
    # the s3a checkpoint failures that otherwise stalled the commit-on-checkpoint sinks.
    t_env.get_config().set("execution.checkpointing.storage", "jobmanager")

    t_env.execute_sql(_kafka_ddl(topic, once))
    select = RAW_SELECT if raw else SELECT_TMPL.format(w=window_s, cell=CELL_SQL)

    if sink == "iceberg":
        t_env.execute_sql(_iceberg_catalog_ddl())
        t_env.execute_sql("CREATE DATABASE IF NOT EXISTS ice.ufms")
        agg_cols = ("window_end TIMESTAMP(3), cell_id STRING, cnt BIGINT, "
                    "n_vehicles BIGINT, avg_speed DOUBLE, emit_t TIMESTAMP(3)")
        cols = RAW_COLS if raw else agg_cols
        # bound metadata.json growth, auto-merge per-commit manifests, sane file size + codec.
        t_env.execute_sql("""
            CREATE TABLE IF NOT EXISTS %s (%s) WITH (
                'write.metadata.delete-after-commit.enabled' = 'true',
                'write.metadata.previous-versions-max' = '10',
                'commit.manifest-merge.enabled' = 'true',
                'write.target-file-size-bytes' = '134217728',
                'write.parquet.compression-codec' = '%s'
            )""" % (ice_tbl, cols, codec))
        stmt = f"INSERT INTO {ice_tbl} {select}"
    else:
        t_env.execute_sql(_sink_ddl(sink, raw))
        stmt = f"INSERT INTO sink_t {select}"

    print(f"[flink/{sink}] executing (once={once} window={window_s}s)")
    result = t_env.execute_sql(stmt)
    if once:
        result.wait()   # bounded source -> job finishes
    print(f"[flink/{sink}] submitted")


def main():
    ap = argparse.ArgumentParser(description="Kafka -> Flink -> {doris,iceberg}")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--window-s", type=int, default=WINDOW_SIZE_S)
    ap.add_argument("--once", action="store_true", help="bounded source then finish (smoke)")
    ap.add_argument("--codec", default="zstd", choices=["zstd", "lz4", "snappy", "gzip"],
                    help="Iceberg Parquet compression codec (Axis 3 codec sweep); "
                         "ignored by the doris sink")
    ap.add_argument("--table", default="",
                    help="override iceberg target table (bare name -> ice.ufms.<name>); "
                         "fresh names sidestep the bloated platform_cells_flink")
    ap.add_argument("--raw", action="store_true",
                    help="pass-through: append raw events (no windowed aggregation) to a raw table")
    args = ap.parse_args()
    run(args.sink, args.window_s, args.once, args.topic, args.codec, args.table, args.raw)


if __name__ == "__main__":
    main()
