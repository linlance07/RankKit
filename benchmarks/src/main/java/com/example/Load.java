package com.example;

import com.sun.management.ThreadMXBean;
import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import io.github.linlance07.rankkit.kafka.KafkaRankKit;
import io.github.linlance07.rankkit.kafka.KafkaSettings;
import io.github.linlance07.rankkit.redis.RedisStorage;
import io.lettuce.core.RedisURI;
import java.lang.management.ManagementFactory;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

/** Single-client closed-loop smoke load. Use dedicated local test services only. */
public final class Load {
    private static final int ITERATIONS = 200;
    private static final List<String> CATALOG = IntStream.range(0, 1000).mapToObj(Integer::toString).toList();

    public static void main(String[] args) throws Exception {
        if (args.length != 1 || !List.of("memory", "redis", "kafka").contains(args[0])) {
            throw new IllegalArgumentException("Choose memory, redis or kafka");
        }
        String mode = args[0];
        var builder = RankKit.builder().applicationId("bench-" + UUID.randomUUID());
        if (!mode.equals("memory")) {
            builder.storage(new RedisStorage(RedisURI.create(System.getProperty("rankkit.redis.uri",
                    "redis://127.0.0.1:6379")), "minilm", Duration.ofMillis(250)));
        }
        try (RankKit kit = mode.equals("kafka")
                ? new KafkaRankKit(builder.build(), new KafkaSettings(Map.of("bootstrap.servers",
                        System.getProperty("rankkit.kafka.bootstrap", "127.0.0.1:9092"))), "v1")
                : builder.build()) {
            if (kit instanceof KafkaRankKit kafka) {
                await(kafka.ready());
            }
            long start = System.nanoTime();
            for (int i = 0; i < CATALOG.size(); i++) {
                String text = (i % 2 == 0 ? "Gaming keyboard model " : "Running shoes model ") + i;
                await(kit.indexItem(CATALOG.get(i), text));
            }
            catchUp(kit);
            double indexingRate = CATALOG.size() * 1e9 / (System.nanoTime() - start);
            long[] visible = new long[20];
            for (int i = 0; i < visible.length; i++) {
                String user = "u" + i;
                start = System.nanoTime();
                await(kit.track("first", user, "0", Action.SAVE));
                while (kit.rankDetailed(user, List.of("1", "0"), id -> id).reason()
                        != RankResult.Reason.PERSONALIZED) {
                    if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(10)) {
                        throw new IllegalStateException("Event never became visible");
                    }
                    Thread.sleep(2);
                }
                visible[i] = System.nanoTime() - start;
            }
            Arrays.sort(visible);
            double freshness = percentile(visible, 95);
            System.out.printf(Locale.ROOT, "%s index=%.1f items/s visibility-p95=%.3f ms%n",
                    mode, indexingRate, freshness);
            Instant eventTime = Instant.now();
            await(kit.track("second", "u0", "1", Action.PURCHASE, eventTime));
            catchUp(kit);
            var before = kit.similarities("u0", List.of("0", "1"));
            await(kit.track("second", "u0", "1", Action.PURCHASE, eventTime));
            catchUp(kit);
            if (before.size() != 2 || !before.equals(kit.similarities("u0", List.of("0", "1")))) {
                throw new IllegalStateException("Redelivery changed the profile");
            }
            double worst = 0;
            for (int size : List.of(10, 100, 1000)) {
                worst = Math.max(worst, measure(kit, CATALOG.subList(0, size)));
            }
            var stats = kit.stats();
            System.out.println(stats);
            if (worst > (mode.equals("memory") ? 10 : 100)
                    || freshness > (mode.equals("kafka") ? 2000 : 250)
                    || stats.failedWrites() != 0 || stats.deadLetters() != 0 || stats.storageFallbacks() != 0) {
                throw new IllegalStateException("Reference budget exceeded or unexpected fallback");
            }
        }
    }

    private static double measure(RankKit kit, List<String> items) {
        var expected = new HashSet<>(items);
        var allocations = ManagementFactory.getPlatformMXBean(ThreadMXBean.class);
        if (!allocations.isThreadAllocatedMemorySupported() || !allocations.isThreadAllocatedMemoryEnabled()) {
            throw new IllegalStateException("Use a JDK with thread allocation accounting enabled");
        }
        for (int i = 0; i < 30; i++) {
            kit.rank("u0", items, id -> id);
        }
        long[] elapsed = new long[ITERATIONS];
        long allocated = 0;
        long bytes = kit.stats().rankingBytesRead();
        long last = System.nanoTime();
        for (int i = 0; i < ITERATIONS; i++) {
            long initial = allocations.getCurrentThreadAllocatedBytes();
            long start = System.nanoTime();
            var result = kit.rankDetailed("u0", items, id -> id);
            elapsed[i] = System.nanoTime() - start;
            allocated += allocations.getCurrentThreadAllocatedBytes() - initial;
            if (result.scoredCount() != items.size() || result.items().size() != items.size()
                    || !expected.equals(new HashSet<>(result.items()))) {
                throw new IllegalStateException("Incomplete candidate list");
            }
        }
        double throughput = ITERATIONS * 1e9 / (System.nanoTime() - last);
        bytes = kit.stats().rankingBytesRead() - bytes;
        Arrays.sort(elapsed);
        System.out.printf(Locale.ROOT, "%4d qps=%.1f p50=%.3f p95=%.3f p99=%.3f ms caller-B/op=%d read-B/op=%d%n",
                items.size(), throughput, percentile(elapsed, 50), percentile(elapsed, 95),
                percentile(elapsed, 99), allocated / ITERATIONS, bytes / ITERATIONS);
        return percentile(elapsed, 95);
    }

    private static double percentile(long[] sorted, int percent) {
        return sorted[(int) Math.ceil(sorted.length * percent / 100.0) - 1] / 1e6;
    }

    private static void catchUp(RankKit kit) throws Exception {
        if (kit instanceof KafkaRankKit distributed) {
            long start = System.nanoTime();
            while (distributed.lag() > 0) {
                if (System.nanoTime() - start > TimeUnit.MINUTES.toNanos(2)) {
                    throw new IllegalStateException("Consumer lag did not reach zero");
                }
                Thread.sleep(50);
            }
        }
    }

    private static void await(CompletionStage<Void> stage) throws Exception {
        stage.toCompletableFuture().get(30, TimeUnit.SECONDS);
    }
}
