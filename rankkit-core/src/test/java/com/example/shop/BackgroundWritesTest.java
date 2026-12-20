package com.example.shop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult.Reason;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BackgroundWritesTest {
    @Test
    void blockedInferenceDoesNotBlockReadsAndTheQueueRejectsExcessWrites() {
        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        AtomicInteger inferences = new AtomicInteger();
        Embedder model = new Embedder() {
            @Override
            public int dimensions() {
                return 1;
            }

            @Override
            public float[] embed(String text) {
                inferences.incrementAndGet();
                started.complete(null);
                release.orTimeout(10, TimeUnit.SECONDS).join();
                return new float[] {1};
            }
        };
        CompletableFuture<Void> last;
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(model).build()) {
            try {
                var indexing = kit.indexItem("item", "text").toCompletableFuture();
                started.orTimeout(5, TimeUnit.SECONDS).join();
                assertFalse(indexing.isDone());
                assertEquals(Reason.COLD_START, kit.rankDetailed("u", List.of("item"), id -> id).reason());
                for (int i = 0; i < 1023; i++) {
                    kit.track("e", "u", "item", Action.VIEW);
                }
                last = kit.track("last", "u", "item", Action.VIEW).toCompletableFuture();
                var rejected = kit.indexItem("extra", "text").toCompletableFuture();
                assertInstanceOf(RejectedExecutionException.class,
                        assertThrows(CompletionException.class, rejected::join).getCause());
                assertEquals(1024, kit.stats().queueDepth());
                assertEquals(1, kit.stats().failedWrites());
            } finally {
                release.complete(null);
            }
        }
        assertTrue(last.isDone());
        last.join();
        assertEquals(1, inferences.get());
    }

    @Test
    void shutdownReportsOnlyUnresolvedEventsOnce() {
        List<String> failures = new ArrayList<>();
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(TestEmbedder.shop())
                .onMissingItem((user, event) -> failures.add(user + "/" + event)).build()) {
            kit.track("resolved", "u", "known", Action.VIEW).toCompletableFuture().join();
            kit.indexItem("known", "Running Shoes").toCompletableFuture().join();
            kit.track("pending", "u", "unknown", Action.SAVE).toCompletableFuture().join();
            kit.track("pending", "u", "unknown", Action.SAVE).toCompletableFuture().join();
        }
        assertEquals(List.of("u/pending"), failures);
    }

    @Test
    void lateIndexCannotResurrectAnExpiredEvent() {
        CompletableFuture<String> failure = new CompletableFuture<>();
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(TestEmbedder.shop())
                .missingItemTimeout(Duration.ofMillis(20))
                .onMissingItem((user, event) -> failure.complete(user + "/" + event)).build()) {
            kit.track("e", "u", "missing", Action.SAVE).toCompletableFuture().join();
            assertEquals("u/e", failure.orTimeout(5, TimeUnit.SECONDS).join());
            kit.indexItem("missing", "Running Shoes").toCompletableFuture().join();
            assertEquals(Reason.COLD_START, kit.rankDetailed("u", List.of("missing"), id -> id).reason());
        }
    }
}
