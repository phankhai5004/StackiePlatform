package topk;

import com.uber.h3core.H3Core;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Properties;

/**
 * Native PyFlink-free top-K job. All per-record work (parse, H3, windowing,
 * sketch update, top-K) runs in the JVM — no Apache Beam / Python round-trip —
 * so it sustains the medium-slice fanout that the PyFlink DataStream job could
 * not. Rows are written to Doris with the official flink-doris-connector.
 * Output and accuracy semantics match the Python jobs.
 */
public class TopKJob {

    static final String DORIS_FE   = "stackie1:8030";
    static final String DORIS_USER = "root";
    static final String DORIS_PASS = "Stackie@DATN253";

    static final DateTimeFormatter DT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);

    static int envInt(String k, int def) {
        String v = System.getenv(k);
        try { return v == null ? def : Integer.parseInt(v.trim()); } catch (Exception e) { return def; }
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> a = parseArgs(args);
        String algo   = a.getOrDefault("algo", "ss");
        double eps    = Double.parseDouble(a.getOrDefault("epsilon", "0.01"));
        int k         = Integer.parseInt(a.getOrDefault("k", "10"));
        String runId  = a.get("run-id");
        String topic  = a.getOrDefault("topic", "ufms.telemetry");
        int par       = Integer.parseInt(a.getOrDefault("parallelism", "12"));
        if (runId == null) throw new IllegalArgumentException("--run-id required");

        // Window params come from args (fall back to env, then default) so they
        // are serialized into the operators — TM JVMs do not see the client env.
        int windowSize = Integer.parseInt(a.getOrDefault("window-size", String.valueOf(envInt("WINDOW_SIZE_S", 300))));
        int slideSize  = Integer.parseInt(a.getOrDefault("slide-size",  String.valueOf(envInt("SLIDE_SIZE_S", 10))));
        int watermark  = Integer.parseInt(a.getOrDefault("watermark",   String.valueOf(envInt("WATERMARK_S", 30))));

        Configuration cfg = new Configuration();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(cfg);
        env.setParallelism(par);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("stackie1:9092,stackie2:9092,stackie3:9092")
                .setTopics(topic)
                .setGroupId("topk-flinkj-" + runId)
                .setStartingOffsets("earliest".equals(a.getOrDefault("start-offset", "latest"))
                        ? OffsetsInitializer.earliest() : OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        WatermarkStrategy<String> wm = WatermarkStrategy
                .<String>forBoundedOutOfOrderness(Duration.ofSeconds(watermark))
                .withIdleness(Duration.ofSeconds(watermark))
                .withTimestampAssigner((event, ts) -> (long) num(event, "event_t") * 1000L);

        DataStream<String> raw = env.fromSource(source, wm, "kafka-ufms-telemetry");

        DataStream<String> rows = raw.flatMap(new Fanout(windowSize, slideSize))
           .returns(Types.TUPLE(Types.LONG, Types.STRING, Types.DOUBLE))
           .keyBy(t -> t.f0)
           .process(new WindowSketch(algo, eps, k, runId, watermark))
           .returns(Types.STRING)
           .name("window-sketch-" + algo);

        rows.sinkTo(buildDorisSink(runId)).name("doris-topk-cells");

        env.execute("topkj_" + algo + "_" + runId);
    }

    static DorisSink<String> buildDorisSink(String runId) {
        DorisOptions options = DorisOptions.builder()
                .setFenodes(DORIS_FE)
                .setTableIdentifier("ufms.topk_cells")
                .setUsername(DORIS_USER)
                .setPassword(DORIS_PASS)
                .build();
        Properties props = new Properties();
        props.setProperty("format", "json");
        props.setProperty("read_json_by_line", "true");
        // Sanitise label prefix: Doris labels allow [A-Za-z0-9_-] only.
        String label = ("topkj_" + runId).replaceAll("[^A-Za-z0-9_-]", "_");
        DorisExecutionOptions exec = DorisExecutionOptions.builder()
                .setStreamLoadProp(props)
                .setLabelPrefix(label)
                .setBatchMode(true)             // buffered batch loader, no checkpoint needed
                .setBufferFlushMaxRows(50000)
                .setBufferFlushIntervalMs(2000)
                .disable2PC()                    // at-least-once; bench has no failures
                .build();
        return DorisSink.<String>builder()
                .setDorisOptions(options)
                .setDorisReadOptions(DorisReadOptions.builder().build())
                .setDorisExecutionOptions(exec)
                .setSerializer(new SimpleStringSerializer())
                .build();
    }

    // ── fan-out: event → (window_end_s, cell, emit_t) per overlapping window ──
    static final class Fanout implements FlatMapFunction<String, Tuple3<Long, String, Double>> {
        private final int windowSize, slideSize;
        private transient H3Core h3;
        Fanout(int windowSize, int slideSize) { this.windowSize = windowSize; this.slideSize = slideSize; }
        public void flatMap(String event, Collector<Tuple3<Long, String, Double>> out) {
            try {
                if (h3 == null) h3 = H3Core.newInstance();
                long t = (long) num(event, "event_t");
                double et = num(event, "emit_t");
                double y = num(event, "y");
                double x = num(event, "x");
                String cell = h3.latLngToCellAddress(y, x, 8);
                long wsMax = (t / slideSize) * slideSize;
                long wsMin = wsMax - windowSize + slideSize;
                for (long ws = wsMin; ws <= wsMax; ws += slideSize) {
                    out.collect(Tuple3.of(ws + windowSize, cell, et));
                }
            } catch (Exception ignored) { }
        }
    }

    // ── per-window sketch state + event-time timer emit ──────────────────────
    static final class WindowSketch
            extends KeyedProcessFunction<Long, Tuple3<Long, String, Double>, String> {
        private final String algo; private final double eps; private final int k; private final String runId;
        private final int watermark;
        private transient ValueState<Sketches.Sketch> sketchState;
        private transient ValueState<Double> maxEmitState;
        private transient ValueState<Boolean> emittedState;

        WindowSketch(String algo, double eps, int k, String runId, int watermark) {
            this.algo = algo; this.eps = eps; this.k = k; this.runId = runId; this.watermark = watermark;
        }

        @Override public void open(Configuration c) {
            sketchState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("sketch", Sketches.Sketch.class));
            maxEmitState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("maxEmit", Double.class));
            emittedState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("emitted", Boolean.class));
        }

        @Override public void processElement(Tuple3<Long, String, Double> v, Context ctx, Collector<String> out)
                throws Exception {
            long we = v.f0; String cell = v.f1; double et = v.f2;
            // Window already closed+emitted (timer fired): a late straggler would
            // recreate state, register a new timer, and re-emit — overwriting the
            // good rows via the topk_cells UNIQUE KEY. Drop it (past-watermark late).
            Boolean done = emittedState.value();
            if (done != null && done) return;
            Sketches.Sketch sk = sketchState.value();
            if (sk == null) sk = Sketches.make(algo, k, eps);
            sk.update(cell);
            sketchState.update(sk);
            Double prev = maxEmitState.value();
            if (prev == null || et > prev) maxEmitState.update(et);
            ctx.timerService().registerEventTimeTimer((we + watermark) * 1000L);
        }

        @Override public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
            Sketches.Sketch sk = sketchState.value();
            if (sk == null) return;
            long we = ts / 1000L - watermark;
            String emitDt = DT.format(Instant.now());
            String windowEnd = DT.format(Instant.ofEpochSecond(we));
            Double maxEmit = maxEmitState.value();
            double nowMs = System.currentTimeMillis();
            String latMs = (maxEmit != null && maxEmit > 0)
                    ? String.format("%.1f", nowMs - maxEmit * 1000.0) : null;
            int rank = 1;
            for (Map.Entry<String, Long> e : sk.topk(k)) {
                out.collect(jsonRow(windowEnd, algo, runId, rank, e.getKey(), e.getValue(), emitDt, latMs));
                rank++;
            }
            sketchState.clear();
            maxEmitState.clear();
            emittedState.update(Boolean.TRUE);
        }

        private static String jsonRow(String we, String algo, String runId, int rank,
                                      String cell, long cnt, String emitDt, String latMs) {
            StringBuilder s = new StringBuilder(160);
            s.append("{\"window_end\":\"").append(we).append("\",")
             .append("\"engine\":\"flink\",")
             .append("\"algo\":\"").append(algo).append("\",")
             .append("\"run_id\":\"").append(runId).append("\",")
             .append("\"rank\":").append(rank).append(',')
             .append("\"cell_id\":\"").append(cell).append("\",")
             .append("\"approx_cnt\":").append(cnt).append(',')
             .append("\"emit_t\":\"").append(emitDt).append("\"");
            if (latMs != null) s.append(",\"latency_ms\":").append(latMs);
            s.append('}');
            return s.toString();
        }
    }

    // ── helpers ──────────────────────────────────────────────────────────────
    /** Extract a numeric field from the flat producer JSON (no JSON lib). */
    static double num(String json, String key) {
        String pat = "\"" + key + "\"";
        int i = json.indexOf(pat);
        if (i < 0) return 0;
        i = json.indexOf(':', i + pat.length());
        if (i < 0) return 0;
        i++;
        int n = json.length();
        while (i < n && (json.charAt(i) == ' ' || json.charAt(i) == '\t')) i++;
        int s = i;
        while (i < n) {
            char c = json.charAt(i);
            if (Character.isDigit(c) || c == '-' || c == '+' || c == '.' || c == 'e' || c == 'E') i++;
            else break;
        }
        try { return Double.parseDouble(json.substring(s, i)); } catch (Exception e) { return 0; }
    }

    static Map<String, String> parseArgs(String[] args) {
        java.util.HashMap<String, String> m = new java.util.HashMap<>();
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].startsWith("--")) m.put(args[i].substring(2), args[i + 1]);
        }
        return m;
    }
}
