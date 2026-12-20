package io.github.linlance07.rankkit;

import java.util.Random;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** Only the production cosine calculation; no sorting, storage or model inference. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(1)
@Warmup(iterations = 2, time = 500, timeUnit = TimeUnit.MILLISECONDS)
@Measurement(iterations = 4, time = 500, timeUnit = TimeUnit.MILLISECONDS)
public class ScoringBenchmark {
    @Param({"10", "100", "1000"})
    public int size;
    private Profile profile;
    private float[][] items;

    @Setup
    public void setup() {
        Random random = new Random(42);
        items = new float[size][384];
        for (float[] vector : items) {
            double squares = 0;
            for (int i = 0; i < vector.length; i++) {
                vector[i] = random.nextFloat() - 0.5f;
                squares += vector[i] * vector[i];
            }
            double norm = Math.sqrt(squares);
            for (int i = 0; i < vector.length; i++) {
                vector[i] = (float) (vector[i] / norm);
            }
        }
        profile = new Profile(items[0], 1.0);
    }

    @Benchmark
    public double score() {
        double total = 0;
        for (float[] vector : items) {
            total += profile.similarity(vector);
        }
        return total;
    }
}
