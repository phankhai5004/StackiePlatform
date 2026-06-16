package anomaly;

import java.io.Serializable;

/**
 * Online speed-anomaly detectors for the native-JVM Flink job, the Java port of
 * stackie.detectors. One detector instance lives per H3 cell in Flink keyed state
 * and sees that cell's window-mean speed series in event-time order.
 *
 * Only the three statistic-based detectors are ported. The Half-Space Trees
 * detector (hst) is a River (Python) model and is intentionally Spark/Python only;
 * the engine-comparison sweep (A2) uses the ewma_z baseline, which all three engines
 * implement, so cross-engine parity holds.
 */
public final class Detectors {

    public interface Detector extends Serializable {
        void update(double value);
        double score(double value);
        boolean isAnomaly(double value);
    }

    /** make(name, threshold); pass Double.NaN to use the detector's default. */
    public static Detector make(String name, double threshold) {
        switch (name) {
            case "ewma_z":      return new EwmaZ(Double.isNaN(threshold) ? 3.0 : threshold);
            case "welford_z":   return new WelfordZ(Double.isNaN(threshold) ? 3.0 : threshold);
            case "pagehinkley": return new PageHinkley(Double.isNaN(threshold) ? 30.0 : threshold);
            default:
                throw new IllegalArgumentException(
                    "Unknown/unsupported Flink detector '" + name
                    + "'. Use ewma_z | welford_z | pagehinkley (hst is Python-only).");
        }
    }

    /** EWMA mean + EWMA mean-absolute-deviation -> robust z-score. */
    public static final class EwmaZ implements Detector {
        private static final double MAD_TO_STD = 1.2533; // sqrt(pi/2)
        private final double alpha, threshold;
        private final int warmup;
        private double mean = 0.0, mad = 0.0;
        private int n = 0;

        EwmaZ(double threshold) { this(0.02, threshold, 20); }
        EwmaZ(double alpha, double threshold, int warmup) {
            this.alpha = alpha; this.threshold = threshold; this.warmup = warmup;
        }
        public double score(double value) {
            if (n < warmup) return 0.0;
            double std = MAD_TO_STD * mad;
            if (std <= 1e-9) return 0.0;
            return Math.abs(value - mean) / std;
        }
        public boolean isAnomaly(double value) { return score(value) >= threshold; }
        public void update(double value) {
            if (n == 0) { mean = value; mad = 0.0; }
            else {
                double dev = Math.abs(value - mean);
                mean += alpha * (value - mean);
                mad  += alpha * (dev - mad);
            }
            n++;
        }
    }

    /** Welford running mean/variance -> classic z-score. */
    public static final class WelfordZ implements Detector {
        private final double threshold;
        private final int warmup;
        private int n = 0;
        private double mean = 0.0, m2 = 0.0;

        WelfordZ(double threshold) { this(threshold, 20); }
        WelfordZ(double threshold, int warmup) { this.threshold = threshold; this.warmup = warmup; }
        private double std() { return n < 2 ? 0.0 : Math.sqrt(m2 / (n - 1)); }
        public double score(double value) {
            if (n < warmup) return 0.0;
            double s = std();
            if (s <= 1e-9) return 0.0;
            return Math.abs(value - mean) / s;
        }
        public boolean isAnomaly(double value) { return score(value) >= threshold; }
        public void update(double value) {
            n++;
            double delta = value - mean;
            mean += delta / n;
            m2 += delta * (value - mean);
        }
    }

    /** Two-sided Page-Hinkley change-point test on a true incremental mean. */
    public static final class PageHinkley implements Detector {
        private final double delta, lam;
        private final int warmup;
        private int n = 0;
        private double mean = 0.0, cumUp = 0.0, minUp = 0.0, cumDn = 0.0, minDn = 0.0;

        PageHinkley(double lam) { this(1.0, lam, 20); }
        PageHinkley(double delta, double lam, int warmup) {
            this.delta = delta; this.lam = lam; this.warmup = warmup;
        }
        public double score(double value) {
            if (n < warmup) return 0.0;
            return Math.max(cumUp - minUp, cumDn - minDn);
        }
        public boolean isAnomaly(double value) { return score(value) >= lam; }
        public void update(double value) {
            n++;
            mean += (value - mean) / n;
            cumUp += value - mean - delta;
            minUp = Math.min(minUp, cumUp);
            cumDn += mean - value - delta;
            minDn = Math.min(minDn, cumDn);
        }
    }

    private Detectors() {}
}
