package io.github.linlance07.rankkit.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.Interaction;
import io.github.linlance07.rankkit.Profile;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult.Reason;
import io.github.linlance07.rankkit.RankStore;
import io.github.linlance07.rankkit.UserState;
import io.lettuce.core.RedisURI;
import java.net.ServerSocket;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.testcontainers.containers.GenericContainer;

class StorageTest {
    private static final List<String> ORIGINAL = List.of("b", "unknown", "a");
    private static final List<String> PERSONALIZED = List.of("a", "unknown", "b");
    private static final Duration TIMEOUT = Duration.ofMillis(250);
    private final String app = "test-" + UUID.randomUUID();

    static RankKit.Builder builder(String application) {
        return RankKit.builder().applicationId(application).embedder(new Embedder() {
            @Override
            public int dimensions() {
                return 2;
            }

            @Override
            public float[] embed(String text) {
                return text.equals("a") ? new float[] {1, 0} : new float[] {0, 1};
            }
        });
    }

    @Test
    void applyingDeadlinePreservesSentinelDiscoveryAndTls() {
        RedisURI original = RedisURI.Builder.sentinel("first", 26379, "primary")
                .withSentinel("second", 26379).withSsl(true).build();
        RedisURI copy = RedisStore.withTimeout(original, TIMEOUT);
        assertEquals("primary", copy.getSentinelMasterId());
        assertEquals(List.of("first", "second"), copy.getSentinels().stream().map(RedisURI::getHost).toList());
        assertTrue(copy.isSsl());
    }

    @Test
    void memoryContract() {
        try (RankKit memory = builder(app).build()) {
            contract(memory, memory);
        }
    }

    private void contract(RankKit writer, RankKit reader) {
        assertEquals(Reason.COLD_START, reader.rankDetailed("u", ORIGINAL, id -> id).reason());
        writer.indexItem("a", "a").toCompletableFuture().join();
        writer.indexItem("b", "b").toCompletableFuture().join();
        Instant time = Instant.now();
        writer.track("1", "u", "a", Action.SAVE, time).toCompletableFuture().join();
        reader.track("2", "u", "b", Action.VIEW, time).toCompletableFuture().join();
        assertEquals(PERSONALIZED, reader.rank("u", ORIGINAL, id -> id));
        assertEquals(PERSONALIZED, writer.rank("u", ORIGINAL, id -> id));
        assertEquals(ORIGINAL, reader.rank("new", ORIGINAL, id -> id));
        writer.indexItem("discard", "b").toCompletableFuture().join();
        writer.track("3", "remove", "discard", Action.SAVE).toCompletableFuture().join();
        writer.removeItem("discard").toCompletableFuture().join();
        assertTrue(reader.isRemoved("discard"));
        assertEquals(Reason.COLD_START, reader.rankDetailed("remove", ORIGINAL, id -> id).reason());
        writer.eraseUser("u").toCompletableFuture().join();
        assertTrue(reader.isErased("u"));
        assertEquals(Reason.COLD_START, reader.rankDetailed("u", ORIGINAL, id -> id).reason());
    }

    @Test
    void unresponsiveServerPreservesEverySlotWithinBudget() throws Exception {
        try (ServerSocket stalled = new ServerSocket(0, 1, java.net.InetAddress.getLoopbackAddress());
                RankKit kit = builder(app).storage(new RedisStorage(
                        RedisURI.create(stalled.getInetAddress().getHostAddress(), stalled.getLocalPort()),
                        "fixture", TIMEOUT)).build()) {
            long start = System.nanoTime();
            var result = kit.rankDetailed("u", ORIGINAL, id -> id);
            long elapsed = System.nanoTime() - start;
            assertEquals(Reason.STORAGE_UNAVAILABLE, result.reason());
            assertEquals(1, kit.stats().storageFallbacks());
            assertEquals(ORIGINAL, result.items());
            assertEquals(0, result.scoredCount());
            assertTrue(elapsed < TIMEOUT.plusMillis(150).toNanos(), "Fallback took " + elapsed + " ns");
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "rankkit.redis.it", matches = "true")
    void sharedRedisContract() throws InterruptedException {
        String external = System.getProperty("rankkit.redis.uri");
        if (external != null) {
            shared(RedisURI.create(external));
            return;
        }
        try (GenericContainer<?> redis = new GenericContainer<>("redis:7.2.17-alpine").withExposedPorts(6379)) {
            redis.start();
            shared(RedisURI.create(redis.getHost(), redis.getMappedPort(6379)));
        }
    }

    private void shared(RedisURI uri) throws InterruptedException {
        RankStore.Factory storage = new RedisStorage(uri, "fixture", TIMEOUT);
        var context = new RankStore.Context(app, 2, Map.of(Action.VIEW, 1.0),
                Duration.ofDays(14), Duration.ofDays(90), 100, Clock.systemUTC());
        try (var store = storage.open(context)) {
            // Erasure races a first delivery between its read and compare-and-set.
            var event = new Interaction("first", "gone", "a", Action.VIEW, Instant.now());
            store.update("gone", previous -> {
                store.erase("gone");
                return new UserState(List.of(event), List.of(), new Profile(new float[] {1, 0}, 1));
            });
            assertTrue(store.erased("gone"));
        }
        try (RankKit first = builder(app).storage(storage).build();
                RankKit second = builder(app).storage(storage).build();
                RankKit other = builder(app + "-other").storage(storage).build();
                RankKit generation = builder(app).storage(new RedisStorage(uri, "v2", TIMEOUT)).build()) {
            contract(first, second);
            contract(other, other);
            assertEquals(Reason.COLD_START, generation.rankDetailed("u", ORIGINAL, id -> id).reason());
            assertThrows(IllegalArgumentException.class,
                    () -> first.rank("u", Collections.nCopies(1001, "a"), id -> id));
            Instant time = Instant.now();
            CompletableFuture.allOf(
                    first.track("a1", "race", "a", Action.SAVE, time).toCompletableFuture(),
                    second.track("a2", "race", "a", Action.SAVE, time).toCompletableFuture()
            ).orTimeout(5, TimeUnit.SECONDS).join();
            first.track("b1", "race", "b", Action.PURCHASE, time).toCompletableFuture().join();
            second.track("b1", "race", "b", Action.PURCHASE, time).toCompletableFuture().join();
            // Two saves outweigh one purchase but not two. Lost writes or retries reverse the list.
            assertEquals(PERSONALIZED, second.rank("race", ORIGINAL, id -> id));

            first.track("late", "waiting", "later", Action.SAVE).toCompletableFuture().join();
            second.indexItem("later", "a").toCompletableFuture().join();
            long start = System.nanoTime();
            while (second.rankDetailed("waiting", ORIGINAL, id -> id).reason() == Reason.COLD_START
                    && System.nanoTime() - start < TimeUnit.SECONDS.toNanos(5)) {
                Thread.sleep(25);
            }
            assertEquals(PERSONALIZED, second.rank("waiting", ORIGINAL, id -> id));

            first.track("old", "aging", "b", Action.PURCHASE, time.minus(Duration.ofDays(20)))
                    .toCompletableFuture().join();
            first.track("recent", "aging", "a", Action.VIEW, time).toCompletableFuture().join();
            assertEquals(ORIGINAL, second.rank("aging", ORIGINAL, id -> id));
            try (RankKit later = builder(app).storage(storage)
                    .clock(Clock.offset(Clock.systemUTC(), Duration.ofDays(75))).build()) {
                assertEquals(PERSONALIZED, later.rank("aging", ORIGINAL, id -> id));
            }
        }
    }
}
