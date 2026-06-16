package anomaly;

import com.uber.h3core.H3Core;

import org.apache.doris.flink.cfg.DorisExecutionOptions;
import org.apache.doris.flink.cfg.DorisOptions;
import org.apache.doris.flink.cfg.DorisReadOptions;
import org.apache.doris.flink.sink.DorisSink;
import org.apache.doris.flink.sink.writer.serializer.SimpleStringSerializer;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple4;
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
 * Native-JVM online speed-anomaly job. Counterpart of TopKJob for the anomaly axis.
 * Keyed by H3 cell: each cell holds a MapState of its open windows' (sum, count) of
 * speed and one persistent online detector. Window-close timers fire in event-time
 * order, so the detector sees the cell's window-mean series in order, just like the
 * Spark/Python jobs and the offline oracle. Output -> ufms.cell_anomalies.
 */
public class AnomalyJob {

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
        String detector = a.getOrDefault("detector", "ewma_z");
        double threshold = Double.parseDouble(a.getOrDefault("threshold", "NaN"));
        String runId   = a.get("run-id");
        String topic   = a.getOrDefault("topic", "ufms.telemetry");
        int par        = Integer.parseInt(a.getOrDefault("parallelism", "12"));
        int minCount   = Integer.parseInt(a.getOrDefault("min-count", "5"));
        if (runId == null) throw new IllegalArgumentException("--run-id required");

        int windowSize = Integer.parseInt(a.getOrDefault("window-size", String.valueOf(envInt("WINDOW_SIZE_S", 300))));
        int slideSize  = Integer.parseInt(a.getOrDefault("slide-size",  String.valueOf(envInt("SLIDE_SIZE_S", 10))));
        int watermark  = Integer.parseInt(a.getOrDefault("watermark",   String.valueOf(envInt("WATERMARK_S", 30))));

        Configuration cfg = new Configuration();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(cfg);
        env.setParallelism(par);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("stackie1:9092,stackie2:9092,stackie3:9092")
                .setTopics(topic)
                .setGroupId("anomaly-flinkj-" + runId)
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
           .returns(Types.TUPLE(Types.LONG, Types.STRING, Types.DOUBLE, Types.DOUBLE))
           .keyBy(t -> t.f1)   // key by cell: detector persists across windows
           .process(new CellAnomaly(detector, threshold, runId, watermark, minCount))
           .returns(Types.STRING)
           .name("cell-anomaly-" + detector);

        rows.sinkTo(buildDorisSink(runId)).name("doris-cell-anomalies");

        env.execute("anomalyj_" + detector + "_" + runId);
    }

    static DorisSink<String> buildDorisSink(String runId) {
        DorisOptions options = DorisOptions.builder()
                .setFenodes(DORIS_FE)
                .setTableIdentifier("ufms.cell_anomalies")
                .setUsername(DORIS_USER)
                .setPassword(DORIS_PASS)
                .build();
        Properties props = new Properties();
        props.setProperty("format", "json");
        props.setProperty("read_json_by_line", "true");
        String label = ("anomalyj_" + runId).replaceAll("[^A-Za-z0-9_-]", "_");
        DorisExecutionOptions exec = DorisExecutionOptions.builder()
                .setStreamLoadProp(props)
                .setLabelPrefix(label)
                .setBatchMode(true)
                .setBufferFlushMaxRows(50000)
                .setBufferFlushIntervalMs(2000)
                .disable2PC()
                .build();
        return DorisSink.<String>builder()
                .setDorisOptions(options)
                .setDorisReadOptions(DorisReadOptions.builder().build())
                .setDorisExecutionOptions(exec)
                .setSerializer(new SimpleStringSerializer())
                .build();
    }

    // ── fan-out: event → (window_end_s, cell, speed, emit_t) per overlapping window ──
    static final class Fanout implements FlatMapFunction<String, Tuple4<Long, String, Double, Double>> {
        private final int windowSize, slideSize;
        private transient H3Core h3;
        Fanout(int windowSize, int slideSize) { this.windowSize = windowSize; this.slideSize = slideSize; }
        public void flatMap(String event, Collector<Tuple4<Long, String, Double, Double>> out) {
            try {
                if (h3 == null) h3 = H3Core.newInstance();
                if (event.indexOf("\"speed\"") < 0) return;
                long t = (long) num(event, "event_t");
                double sp = num(event, "speed");
                double et = num(event, "emit_t");
                double y = num(event, "y");
                double x = num(event, "x");
                String cell = h3.latLngToCellAddress(y, x, 8);
                long wsMax = (t / slideSize) * slideSize;
                long wsMin = wsMax - windowSize + slideSize;
                for (long ws = wsMin; ws <= wsMax; ws += slideSize) {
                    out.collect(Tuple4.of(ws + windowSize, cell, sp, et));
                }
            } catch (Exception ignored) { }
        }
    }

    // ── per-cell window accumulators + persistent detector ───────────────────
    static final class CellAnomaly
            extends KeyedProcessFunction<String, Tuple4<Long, String, Double, Double>, String> {
        private final String detectorName; private final double threshold;
        private final String runId; private final int watermark; private final int minCount;
        // per window_end: running speed sum, count, and max producer emit_t (s)
        private transient MapState<Long, Double> windowSum;
        private transient MapState<Long, Long> windowCnt;
        private transient MapState<Long, Double> windowMaxEmit;
        private transient ValueState<Detectors.Detector> detectorState;

        CellAnomaly(String detectorName, double threshold, String runId, int watermark, int minCount) {
            this.detectorName = detectorName; this.threshold = threshold;
            this.runId = runId; this.watermark = watermark; this.minCount = minCount;
        }

        @Override public void open(Configuration c) {
            windowSum = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("windowSum", Types.LONG, Types.DOUBLE));
            windowCnt = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("windowCnt", Types.LONG, Types.LONG));
            windowMaxEmit = getRuntimeContext().getMapState(
                    new MapStateDescriptor<>("windowMaxEmit", Types.LONG, Types.DOUBLE));
            detectorState = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("detector",
                            org.apache.flink.api.common.typeinfo.TypeInformation.of(
                                    new TypeHint<Detectors.Detector>() {})));
        }

        @Override public void processElement(Tuple4<Long, String, Double, Double> v, Context ctx,
                                             Collector<String> out) throws Exception {
            long we = v.f0; double sp = v.f2; double et = v.f3;
            Double s = windowSum.get(we);
            Long n = windowCnt.get(we);
            windowSum.put(we, (s == null ? 0.0 : s) + sp);
            windowCnt.put(we, (n == null ? 0L : n) + 1L);
            Double prev = windowMaxEmit.get(we);
            if (prev == null || et > prev) windowMaxEmit.put(we, et);
            ctx.timerService().registerEventTimeTimer((we + watermark) * 1000L);
        }

        @Override public void onTimer(long ts, OnTimerContext ctx, Collector<String> out) throws Exception {
            long we = ts / 1000L - watermark;
            Long nObj = windowCnt.get(we);
            if (nObj == null) return;
            Double sumObj = windowSum.get(we);
            Double maxEmit = windowMaxEmit.get(we);
            windowSum.remove(we);
            windowCnt.remove(we);
            windowMaxEmit.remove(we);
            long cnt = nObj;
            if (cnt < minCount) return;          // too few samples for a trustworthy mean
            double mean = sumObj / cnt;

            Detectors.Detector det = detectorState.value();
            if (det == null) det = Detectors.make(detectorName, threshold);
            double score = det.score(mean);      // past-only
            boolean flag = det.isAnomaly(mean);
            det.update(mean);                    // then learn
            detectorState.update(det);

            String cell = ctx.getCurrentKey();
            String emitDt = DT.format(Instant.now());
            String windowEnd = DT.format(Instant.ofEpochSecond(we));
            double nowMs = System.currentTimeMillis();
            String latMs = (maxEmit != null && maxEmit > 0)
                    ? String.format("%.1f", nowMs - maxEmit * 1000.0) : null;
            out.collect(jsonRow(windowEnd, detectorName, runId, cell, mean, score, flag, emitDt, latMs));
        }

        private static String jsonRow(String we, String detector, String runId, String cell,
                                      double mean, double score, boolean flag,
                                      String emitDt, String latMs) {
            StringBuilder s = new StringBuilder(200);
            s.append("{\"window_end\":\"").append(we).append("\",")
             .append("\"engine\":\"flink\",")
             .append("\"detector\":\"").append(detector).append("\",")
             .append("\"run_id\":\"").append(runId).append("\",")
             .append("\"cell_id\":\"").append(cell).append("\",")
             .append("\"mean_speed\":").append(String.format("%.3f", mean)).append(',')
             .append("\"score\":").append(String.format("%.5f", score)).append(',')
             .append("\"is_anomaly\":").append(flag).append(',')
             .append("\"emit_t\":\"").append(emitDt).append("\"");
            if (latMs != null) s.append(",\"latency_ms\":").append(latMs);
            s.append('}');
            return s.toString();
        }
    }

    // ── helpers (shared shape with TopKJob) ──────────────────────────────────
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
