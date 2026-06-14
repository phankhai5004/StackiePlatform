package topk;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Native-JVM ports of the five Python top-K sketches (sketches/*.py).
 * Semantics are kept identical so accuracy matches the Python-built oracle.
 * CountMin's FNV-1a hash is replicated bit-for-bit (results depend on it).
 */
public final class Sketches {

    public interface Sketch extends Serializable {
        void update(String key);
        /** Top-k (key,count) descending by count. */
        List<Map.Entry<String, Long>> topk(int k);
    }

    public static Sketch make(String algo, int k, double epsilon) {
        int capacity = Math.max(1, (int) (k / epsilon));
        switch (algo) {
            case "ss":    return new SpaceSaving(capacity);
            case "mg":    return new MisraGries(capacity);
            case "cms":   return new CountMin(epsilon, 0.01, k);
            case "lc":    return new LossyCounting(epsilon);
            case "exact": return new Exact();
            default: throw new IllegalArgumentException("unknown algo " + algo);
        }
    }

    private static List<Map.Entry<String, Long>> topkOf(Map<String, Long> counts, int k) {
        List<Map.Entry<String, Long>> e = new ArrayList<>(counts.entrySet());
        // count desc, then key asc — deterministic tie-break matching the Python
        // sketches (key=lambda x: (-x[1], x[0])) so rank order is reproducible.
        e.sort(Comparator.comparingLong((Map.Entry<String, Long> x) -> x.getValue()).reversed()
                .thenComparing(Map.Entry::getKey));
        return e.subList(0, Math.min(k, e.size()));
    }

    // ── Space-Saving (Metwally 2005) ────────────────────────────────────────
    static final class SpaceSaving implements Sketch {
        private final int capacity;
        private final HashMap<String, Long> counts = new HashMap<>();
        private final HashMap<String, Long> errors = new HashMap<>();
        SpaceSaving(int capacity) { this.capacity = capacity; }

        public void update(String key) {
            Long c = counts.get(key);
            if (c != null) {
                counts.put(key, c + 1);
            } else if (counts.size() < capacity) {
                counts.put(key, 1L);
                errors.put(key, 0L);
            } else {
                String minKey = null;
                long minCount = Long.MAX_VALUE;
                for (Map.Entry<String, Long> e : counts.entrySet()) {
                    if (e.getValue() < minCount) { minCount = e.getValue(); minKey = e.getKey(); }
                }
                counts.remove(minKey);
                errors.remove(minKey);
                counts.put(key, minCount + 1);
                errors.put(key, minCount);
            }
        }
        public List<Map.Entry<String, Long>> topk(int k) { return topkOf(counts, k); }
    }

    // ── Misra-Gries (1982) ──────────────────────────────────────────────────
    static final class MisraGries implements Sketch {
        private final int capacity;
        private HashMap<String, Long> counters = new HashMap<>();
        MisraGries(int capacity) { this.capacity = capacity; }

        public void update(String key) {
            Long c = counters.get(key);
            if (c != null) {
                counters.put(key, c + 1);
            } else if (counters.size() < capacity) {
                counters.put(key, 1L);
            } else {
                HashMap<String, Long> nw = new HashMap<>();
                for (Map.Entry<String, Long> e : counters.entrySet()) {
                    if (e.getValue() > 1) nw.put(e.getKey(), e.getValue() - 1);
                }
                if (nw.size() < capacity) nw.put(key, 1L);
                counters = nw;
            }
        }
        public List<Map.Entry<String, Long>> topk(int k) { return topkOf(counters, k); }
    }

    // ── Exact ───────────────────────────────────────────────────────────────
    static final class Exact implements Sketch {
        private final HashMap<String, Long> counts = new HashMap<>();
        public void update(String key) { counts.merge(key, 1L, Long::sum); }
        public List<Map.Entry<String, Long>> topk(int k) { return topkOf(counts, k); }
    }

    // ── Lossy Counting (Manku & Motwani 2002) ───────────────────────────────
    static final class LossyCounting implements Sketch {
        private final long bucketSize;
        private long n = 0;
        // key -> [count, delta]
        private HashMap<String, long[]> entries = new HashMap<>();
        LossyCounting(double epsilon) { this.bucketSize = Math.max(1, (long) (1.0 / epsilon)); }

        public void update(String key) {
            n += 1;
            long bCurrent = (n - 1) / bucketSize + 1;
            long[] v = entries.get(key);
            if (v != null) {
                v[0] += 1;
            } else {
                entries.put(key, new long[]{1, bCurrent - 1});
            }
            if (n % bucketSize == 0) {
                long bNow = n / bucketSize;
                HashMap<String, long[]> nw = new HashMap<>();
                for (Map.Entry<String, long[]> e : entries.entrySet()) {
                    long[] cd = e.getValue();
                    if (cd[0] + cd[1] > bNow) nw.put(e.getKey(), cd);
                }
                entries = nw;
            }
        }
        public List<Map.Entry<String, Long>> topk(int k) {
            HashMap<String, Long> counts = new HashMap<>();
            for (Map.Entry<String, long[]> e : entries.entrySet()) counts.put(e.getKey(), e.getValue()[0]);
            return topkOf(counts, k);
        }
    }

    // ── Count-Min Sketch (Cormode & Muthukrishnan 2005) ─────────────────────
    static final class CountMin implements Sketch {
        private final int w, d;
        private final long[][] table;
        private final int[] seeds;
        private final HashMap<String, Long> candidates = new HashMap<>();

        CountMin(double epsilon, double delta, int k) {
            this.w = (int) Math.ceil(Math.E / epsilon);
            this.d = (int) Math.ceil(Math.log(1.0 / delta));
            this.table = new long[d][w];
            this.seeds = new int[d];
            for (int i = 0; i < d; i++) seeds[i] = i + 1;
        }

        // FNV-1a variant — must match sketches/count_min.py::_fnv_hash exactly.
        private static int fnvHash(String key, int seed, int w) {
            long h = (2166136261L ^ (seed & 0xFFFF)) & 0xFFFFFFFFL;
            for (byte bb : key.getBytes(StandardCharsets.UTF_8)) {
                int c = bb & 0xFF;
                h ^= c;
                h = (h * 16777619L) & 0xFFFFFFFFL;
            }
            return (int) (h % w);
        }

        public void update(String key) {
            long est = Long.MAX_VALUE;
            for (int i = 0; i < d; i++) {
                int j = fnvHash(key, seeds[i], w);
                table[i][j] += 1;
                if (table[i][j] < est) est = table[i][j];
            }
            candidates.put(key, est);
        }

        private long query(String key) {
            long m = Long.MAX_VALUE;
            for (int i = 0; i < d; i++) m = Math.min(m, table[i][fnvHash(key, seeds[i], w)]);
            return m;
        }

        public List<Map.Entry<String, Long>> topk(int k) {
            List<Map.Entry<String, Long>> refreshed = new ArrayList<>(candidates.size());
            for (String key : candidates.keySet()) {
                refreshed.add(new AbstractMap.SimpleEntry<>(key, query(key)));
            }
            // count desc, then key asc — matches Python CMS topk tie-break.
            refreshed.sort(Comparator.comparingLong((Map.Entry<String, Long> x) -> x.getValue()).reversed()
                    .thenComparing(Map.Entry::getKey));
            return refreshed.subList(0, Math.min(k, refreshed.size()));
        }
    }

    private Sketches() {}
}
