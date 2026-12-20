package io.github.linlance07.rankkit.kafka;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import io.github.linlance07.rankkit.redis.RedisStorage;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;

class KafkaRankKitTest {
    private final String app = "test-" + UUID.randomUUID();
    private static final List<String> ORIGINAL = List.of("b", "a");
    private static final List<String> RANKED = List.of("a", "b");

    private RankKit.Builder builder() {
        return RankKit.builder().applicationId(app).embedder(new Embedder() {
            @Override public int dimensions() { return 2; }
            @Override public float[] embed(String text) {
                return text.equals("a") ? new float[] {1, 0} : new float[] {0, 1};
            }
        });
    }

    private RankKit store(String generation) {
        var uri = RedisURI.create(System.getProperty("rankkit.redis.uri"));
        return builder().storage(new RedisStorage(uri, generation, Duration.ofSeconds(1))).build();
    }

    private KafkaSettings settings() {
        return new KafkaSettings(Map.of("bootstrap.servers", System.getProperty("rankkit.kafka.bootstrap")),
                "rankkit", 2, (short) 1, true, Duration.ofSeconds(2));
    }

    private static void await(CompletionStage<Void> write) throws Exception {
        write.toCompletableFuture().get(15, TimeUnit.SECONDS);
    }

    private static void caughtUp(KafkaRankKit kit) throws Exception {
        long start = System.nanoTime();
        while (kit.lag() != 0) {
            assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(40), "Consumer did not catch up");
            Thread.sleep(100);
        }
    }

    @Test
    void brokerUnavailableFailsWritesButNotRanking() throws Exception {
        var offline = new KafkaSettings(Map.of("bootstrap.servers", "127.0.0.1:1"));
        try (var kit = new KafkaRankKit(builder().build(), offline, "v1")) {
            assertThrows(ExecutionException.class, () -> await(kit.indexItem("a", "a")));
            assertEquals(1, kit.stats().failedWrites());
            assertEquals(ORIGINAL, kit.rank("u", ORIGINAL, id -> id));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "rankkit.kafka.bootstrap", matches = ".+")
    void rebuildPreservesScoresAndDeletesAndKeepsTheOldGenerationOnMismatch() throws Exception {
        var active = new KafkaRankKit(store("blue"), settings(), "blue");
        try (Recovery recovery = new Recovery(active)) {
            await(active.ready());
            await(active.indexItem("a", "a"));
            await(active.indexItem("b", "b"));
            await(active.indexRevision("old", "1", "b"));
            Instant time = Instant.now();
            await(active.track("a1", "user", "a", Action.SAVE, time));
            await(active.trackRevision("b1", "user", "old", "1", Action.PURCHASE, time));
            await(active.track("erase", "retired", "a", Action.SAVE, time));
            caughtUp(active);
            assertEquals(ORIGINAL, active.rank("user", RANKED, id -> id));
            await(active.removeItem("old"));
            await(active.eraseUser("retired"));
            caughtUp(active);
            assertEquals(RANKED, active.rank("user", ORIGINAL, id -> id));
            var check = Recovery.Sample.capture(active, "user", ORIGINAL);
            var bad = new Recovery.Sample(check.user(), ORIGINAL, check.result(), Map.of("a", 0.0));
            assertThrows(IllegalStateException.class, () -> recovery.rebuild(
                    store("invalid"), "invalid", List.of(bad), Duration.ofSeconds(40)));
            assertSame(active, recovery.current());
            recovery.rebuild(store("green"), "green", List.of(check), Duration.ofSeconds(40));
            KafkaRankKit rebuilt = recovery.current();
            assertEquals(RANKED, rebuilt.rank("user", ORIGINAL, id -> id));
            assertTrue(rebuilt.isRemoved("old"));
            assertFalse(rebuilt.isIndexed("old"));
            assertTrue(rebuilt.isErased("retired"));
            assertEquals(RankResult.Reason.COLD_START, rebuilt.rankDetailed("retired", ORIGINAL, id -> id).reason());
            await(rebuilt.track("live", "user", "b", Action.PURCHASE, time));
            caughtUp(active);
            caughtUp(rebuilt);
            recovery.rollback();
            assertSame(active, recovery.current());
            assertEquals(ORIGINAL, active.rank("user", RANKED, id -> id));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "rankkit.kafka.bootstrap", matches = ".+")
    void replaysUncommittedWriteAndHandlesOutOfOrderAndPoisonMessages() throws Exception {
        var settings = settings();
        Instant time = Instant.now();
        // Simulate process loss after the Redis write but before any Kafka offset commit.
        try (var projection = store("v1")) {
            await(projection.indexItem("b", "b"));
            await(projection.track("save", "u", "b", Action.SAVE, time));
        }
        try (var kit = new KafkaRankKit(store("v1"), settings, "v1")) {
            await(kit.ready());
            await(kit.track("save", "u", "b", Action.SAVE, time));
            await(kit.trackRevision("purchase", "u", "source", "1", Action.PURCHASE, time));
            await(kit.indexRevision("source", "1", "a"));
            await(kit.indexItem("a", "a"));
            await(kit.indexItem("b", "b"));
            caughtUp(kit);
            assertEquals(RANKED, kit.rank("u", ORIGINAL, id -> id));
            await(kit.track("unknown", "u", "missing", Action.VIEW, time));
            try (var producer = new KafkaProducer<>(settings.properties(),
                    new StringSerializer(), new ByteArraySerializer())) {
                producer.send(new ProducerRecord<>("rankkit." + app + ".interactions",
                        app + ":u", new byte[] {0})).get(10, TimeUnit.SECONDS);
            }
            caughtUp(kit);
            assertEquals(2, kit.deadLetters());
            assertTrue(kit.retries() > 0);
        }
        try (var next = new KafkaRankKit(store("v1"), settings, "v1")) {
            await(next.ready());
            await(next.track("again", "u", "b", Action.SAVE, time));
            caughtUp(next);
            assertEquals(ORIGINAL, next.rank("u", RANKED, id -> id));
        }
    }
}
