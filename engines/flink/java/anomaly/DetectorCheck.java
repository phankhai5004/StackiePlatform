package anomaly;

import java.io.BufferedReader;
import java.io.InputStreamReader;

/**
 * Cross-implementation correctness harness for the C2 check. Reads a detector name as
 * arg[0] and one double per line from stdin, runs the Java detector prequentially
 * (score() then update(), exactly as the streaming jobs do), and prints the score per
 * line. bench/anomaly_correctness.py feeds the identical series to the Python detector
 * and asserts the score streams match within a float tolerance, proving the Java port
 * in Detectors.java is faithful to stackie.detectors.
 *
 * Build:  javac -d /tmp/dcheck engines/flink/java/anomaly/Detectors.java \
 *               engines/flink/java/anomaly/DetectorCheck.java
 * Run:    java -cp /tmp/dcheck anomaly.DetectorCheck ewma_z < series.txt
 */
public class DetectorCheck {
    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("usage: DetectorCheck <detector> [threshold] < series");
            System.exit(2);
        }
        double threshold = args.length >= 2 ? Double.parseDouble(args[1]) : Double.NaN;
        Detectors.Detector det = Detectors.make(args[0], threshold);
        BufferedReader br = new BufferedReader(new InputStreamReader(System.in));
        StringBuilder out = new StringBuilder();
        String line;
        while ((line = br.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) continue;
            double v = Double.parseDouble(line);
            double score = det.score(v);   // past-only, before learning
            det.update(v);
            out.append(String.format("%.10g%n", score));
        }
        System.out.print(out);
    }
}
