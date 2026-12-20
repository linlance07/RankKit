package io.github.linlance07.rankkit.kafka;

import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** Local cutover controller. Keep both generations consuming until the rollback window closes. */
public final class Recovery implements AutoCloseable {
    private volatile KafkaRankKit current;
    private KafkaRankKit previous;

    public Recovery(KafkaRankKit current) {
        this.current = current;
    }

    /** Obtain the active instance per request rather than retaining an old reference. */
    public KafkaRankKit current() { return current; }

    public record Sample(String user, List<String> candidates, RankResult<String> result,
            Map<String, Double> similarities) {
        public static Sample capture(RankKit kit, String user, List<String> candidates) {
            var result = kit.rankDetailed(user, candidates, id -> id);
            if (result.reason() == RankResult.Reason.STORAGE_UNAVAILABLE) {
                throw new IllegalStateException("Cannot sample unavailable storage");
            }
            return new Sample(user, List.copyOf(candidates), result, kit.similarities(user, candidates));
        }

        private void verify(RankKit kit) {
            var rebuilt = capture(kit, user, candidates);
            if (!result.equals(rebuilt.result) || !similarities.keySet().equals(rebuilt.similarities.keySet())
                    || similarities.entrySet().stream().anyMatch(entry ->
                            Math.abs(entry.getValue() - rebuilt.similarities.get(entry.getKey())) > 1e-5)) {
                throw new IllegalStateException("Replay ranking or score mismatch; original remains active");
            }
        }
    }

    /** Takes ownership after validating a fresh projection, never of an existing active generation. */
    public synchronized void rebuild(RankKit empty, String generation, List<Sample> checks, Duration timeout)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (previous != null || checks.isEmpty() || timeout.isNegative() || timeout.isZero()) {
            throw new IllegalArgumentException("Finalize the previous cutover and supply samples and a timeout");
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        KafkaRankKit candidate = current.standby(empty, generation);
        boolean swapped = false;
        try {
            candidate.ready().toCompletableFuture().get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            while (candidate.lag() > 0) {
                if (System.nanoTime() >= deadline) {
                    throw new TimeoutException("Rebuild did not catch up");
                }
                Thread.sleep(100);
            }
            if (candidate.deadLetters() != 0) {
                throw new IllegalStateException("Rebuild rejected source events");
            }
            checks.forEach(check -> check.verify(candidate));
            if (candidate.lag() != 0 || candidate.deadLetters() != 0 || System.nanoTime() >= deadline) {
                throw new TimeoutException("Rebuild validation did not finish at the live offset");
            }
            previous = current;
            current = candidate;
            swapped = true;
        } finally {
            if (!swapped) {
                candidate.close();
            }
        }
    }

    public synchronized void rollback() throws ExecutionException, InterruptedException {
        if (previous == null || previous.lag() != 0) {
            throw new IllegalStateException("No caught-up rollback generation");
        }
        KafkaRankKit discarded = current;
        current = previous;
        previous = null;
        discarded.close();
    }

    public synchronized void finish() {
        if (previous != null) {
            previous.close();
            previous = null;
        }
    }

    @Override public synchronized void close() {
        try {
            finish();
        } finally {
            current.close();
        }
    }
}
