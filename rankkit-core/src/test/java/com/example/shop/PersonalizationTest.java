package com.example.shop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import io.github.linlance07.rankkit.RankResult.Reason;
import io.github.linlance07.rankkit.ScoringStrategy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/**
 * Shows how interactions change the order, using hand-made vectors: the keyboard and mouse point
 * one way and the shoes point another.
 */
class PersonalizationTest {

    private static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");

    private final Product keyboard = new Product("P101", "Mechanical Gaming Keyboard");
    private final Product mouse = new Product("P102", "Wireless Gaming Mouse");
    private final Product shoes = new Product("P103", "Running Shoes");
    private final Product unknown = new Product("P999", "Not indexed");
    private final TestClock clock = new TestClock(NOW);

    @Test
    void interestsChangeTheOrderButRetriesDoNot() {
        try (RankKit kit = shop().build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, unknown, mouse);

            // Save shoes (3) and view keyboard (1): the shoes still match best.
            await(kit.track("e1", "user-42", shoes.sku(), Action.SAVE));
            await(kit.track("e2", "user-42", keyboard.sku(), Action.VIEW));
            RankResult<Product> result = kit.rankDetailed("user-42", candidates, Product::sku);
            assertEquals(List.of(shoes, unknown, mouse), result.items());
            assertEquals(Reason.PERSONALIZED, result.reason());
            assertEquals(2, result.scoredCount());

            // Also save the keyboard (3): gaming gear now matches best. The unknown item stays put.
            await(kit.track("e3", "user-42", keyboard.sku(), Action.SAVE));
            assertEquals(List.of(mouse, unknown, shoes), kit.rank("user-42", candidates, Product::sku));

            await(kit.track("e1", "user-42", shoes.sku(), Action.SAVE));
            assertEquals(List.of(mouse, unknown, shoes), kit.rank("user-42", candidates, Product::sku));

            RankResult<Product> stranger = kit.rankDetailed("user-7", candidates, Product::sku);
            assertEquals(candidates, stranger.items());
            assertEquals(Reason.COLD_START, stranger.reason());
        }
    }

    @Test
    void applicationsCanReuseItemUserAndEventIdsIndependently() {
        try (RankKit first = shop().build();
                RankKit second = shop().applicationId("outlet").build()) {
            index(first, mouse, shoes);
            index(second, mouse, shoes);
            await(first.indexItem("featured", keyboard.name()));
            await(second.indexItem("featured", shoes.name()));
            List<Product> candidates = List.of(shoes, mouse);

            await(first.track("e1", "user-42", "featured", Action.SAVE));
            assertEquals(Reason.COLD_START, second.rankDetailed("user-42", candidates, Product::sku).reason());

            await(second.track("e1", "user-42", "featured", Action.SAVE));
            assertEquals(List.of(mouse, shoes), first.rank("user-42", candidates, Product::sku));
            assertEquals(List.of(shoes, mouse), second.rank("user-42", List.of(mouse, shoes), Product::sku));
        }
    }

    @Test
    void olderInteractionsCountLessInWhicheverOrderTheyArrive() {
        try (RankKit kit = shop().build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);

            await(kit.track("e1", "fresh", shoes.sku(), Action.SAVE, NOW));
            await(kit.track("e2", "fresh", keyboard.sku(), Action.VIEW, NOW));
            assertEquals(List.of(shoes, mouse), kit.rank("fresh", candidates, Product::sku));

            // The save is two half-lives old, so it counts 3 x 0.25 = 0.75, and it arrives last.
            await(kit.track("e2", "faded", keyboard.sku(), Action.VIEW, NOW));
            await(kit.track("e1", "faded", shoes.sku(), Action.SAVE, NOW.minus(Duration.ofDays(28))));
            assertEquals(List.of(mouse, shoes), kit.rank("faded", candidates, Product::sku));
        }
    }

    @Test
    void usersWithoutRecentActivityGetTheOriginalOrder() {
        try (RankKit kit = shop().build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);
            await(kit.track("e1", "user-42", keyboard.sku(), Action.PURCHASE));
            assertEquals(List.of(mouse, shoes), kit.rank("user-42", candidates, Product::sku));

            clock.advance(Duration.ofDays(91));
            RankResult<Product> result = kit.rankDetailed("user-42", candidates, Product::sku);
            assertEquals(candidates, result.items());
            assertEquals(Reason.COLD_START, result.reason());

            Instant tooOld = clock.instant().minus(Duration.ofDays(91));
            Instant tooFarAhead = clock.instant().plus(Duration.ofHours(1));
            assertThrows(IllegalArgumentException.class,
                    () -> kit.track("e2", "user-42", shoes.sku(), Action.VIEW, tooOld));
            assertThrows(IllegalArgumentException.class,
                    () -> kit.track("e3", "user-42", shoes.sku(), Action.VIEW, tooFarAhead));
        }
    }

    @Test
    void onlyTheMostRecentInteractionsCount() {
        try (RankKit kit = shop().historyLimit(1).build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);
            Instant anHourAgo = NOW.minus(Duration.ofHours(1));

            // The older save arrives last, but the view happened later, so only the view counts.
            await(kit.track("e2", "user-42", keyboard.sku(), Action.VIEW, NOW));
            await(kit.track("e1", "user-42", shoes.sku(), Action.SAVE, anHourAgo));
            assertEquals(List.of(mouse, shoes), kit.rank("user-42", candidates, Product::sku));

            // Redelivering the dropped save must not bring it back, even when a retry gets a newer time.
            await(kit.track("e1", "user-42", shoes.sku(), Action.SAVE, anHourAgo));
            assertEquals(List.of(mouse, shoes), kit.rank("user-42", candidates, Product::sku));
            clock.advance(Duration.ofSeconds(1));
            await(kit.track("e1", "user-42", shoes.sku(), Action.SAVE));
            assertEquals(List.of(mouse, shoes), kit.rank("user-42", candidates, Product::sku));
        }
    }

    @Test
    void interactionsOlderThanTheWindowStopCounting() {
        try (RankKit kit = shop().build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);

            await(kit.track("e1", "user-42", shoes.sku(), Action.PURCHASE));
            clock.advance(Duration.ofDays(20));
            await(kit.track("e2", "user-42", keyboard.sku(), Action.VIEW));
            assertEquals(List.of(shoes, mouse), kit.rank("user-42", candidates, Product::sku));

            // On day 95 the purchase is outside the 90-day window, so only the view counts.
            clock.advance(Duration.ofDays(75));
            RankResult<Product> result = kit.rankDetailed("user-42", candidates, Product::sku);
            assertEquals(List.of(mouse, shoes), result.items());
            assertEquals(Reason.PERSONALIZED, result.reason());
        }
    }

    @Test
    void weightsAndCustomActionsAreConfigurable() {
        Action addToCart = Action.of("add-to-cart");
        try (RankKit kit = shop().weight(Action.VIEW, 5).weight(addToCart, 4).build()) {
            index(kit, keyboard, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);

            await(kit.track("e1", "viewer", shoes.sku(), Action.SAVE));
            await(kit.track("e2", "viewer", keyboard.sku(), Action.VIEW));
            assertEquals(List.of(mouse, shoes), kit.rank("viewer", candidates, Product::sku));

            await(kit.track("e1", "shopper", keyboard.sku(), Action.SAVE));
            await(kit.track("e2", "shopper", shoes.sku(), addToCart));
            assertEquals(List.of(shoes, mouse), kit.rank("shopper", candidates, Product::sku));

            assertThrows(IllegalArgumentException.class,
                    () -> kit.track("e3", "shopper", shoes.sku(), Action.of("wishlist")));
        }
        assertThrows(IllegalArgumentException.class, () -> shop().weight(Action.VIEW, 0));
        assertThrows(IllegalArgumentException.class, () -> shop().weight(Action.VIEW, Double.NaN));
        assertThrows(IllegalArgumentException.class, () -> shop().weight(Action.VIEW, Double.POSITIVE_INFINITY));
    }

    @Test
    void strategiesReorderOnlyScoredSlotsAndTiesKeepTheirOrder() {
        Product listingA = new Product(mouse.sku(), "Mouse, listing A");
        Product listingB = new Product(mouse.sku(), "Mouse, listing B");
        List<Product> candidates = List.of(listingA, unknown, shoes, listingB);

        assertEquals(List.of(shoes, unknown, listingA, listingB),
                rankForShoeFan(ScoringStrategy.SIMILARITY, candidates));
        assertEquals(List.of(listingA, unknown, listingB, shoes),
                rankForShoeFan(candidate -> -candidate.similarity(), candidates));
        assertEquals(candidates, rankForShoeFan(candidate -> 1, candidates));
        // -0.0 and 0.0 are equal scores, so they keep the caller's order too.
        assertEquals(candidates, rankForShoeFan(candidate -> candidate.position() == 0 ? -0.0 : 0.0, candidates));

        assertThrows(IllegalStateException.class, () -> rankForShoeFan(candidate -> Double.NaN, candidates));
        RuntimeException failure = new RuntimeException("strategy failed");
        assertSame(failure, assertThrows(RuntimeException.class,
                () -> rankForShoeFan(candidate -> { throw failure; }, candidates)));
    }

    @Test
    void interactionsWithItemsNotIndexedYetCountOnceIndexed() {
        try (RankKit kit = shop().build()) {
            index(kit, mouse, shoes);
            List<Product> candidates = List.of(shoes, mouse);

            await(kit.track("e1", "user-42", keyboard.sku(), Action.SAVE));
            assertEquals(Reason.COLD_START, kit.rankDetailed("user-42", candidates, Product::sku).reason());

            await(kit.indexItem(keyboard.sku(), keyboard.name()));
            assertEquals(List.of(mouse, shoes), kit.rank("user-42", candidates, Product::sku));
        }
    }

    @Test
    void interestsThatCancelOutAreTreatedAsNoSignal() {
        TestEmbedder opposites = new TestEmbedder(Map.of("Left", new float[] {1, 0}, "Right", new float[] {-1, 0}));
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(opposites).clock(clock).build()) {
            await(kit.indexItem("L", "Left"));
            await(kit.indexItem("R", "Right"));
            await(kit.track("e1", "user-42", "L", Action.VIEW));
            await(kit.track("e2", "user-42", "R", Action.VIEW));

            List<String> candidates = List.of("R", "L");
            RankResult<String> result = kit.rankDetailed("user-42", candidates, Function.identity());
            assertEquals(candidates, result.items());
            assertEquals(Reason.COLD_START, result.reason());
        }
    }

    @Test
    void invalidEmbedderOutputFailsIndexing() {
        TestEmbedder broken = new TestEmbedder(Map.of(
                "too many values", new float[] {1, 0, 0},
                "not a number", new float[] {Float.NaN, 1},
                "all zeros", new float[] {0, 0}));
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(broken).build()) {
            for (String text : List.of("too many values", "not a number", "all zeros")) {
                CompletionException failure = assertThrows(CompletionException.class,
                        () -> await(kit.indexItem("P1", text)), text);
                assertInstanceOf(IllegalStateException.class, failure.getCause(), text);
            }
            CompletionException failure = assertThrows(CompletionException.class,
                    () -> await(kit.indexItem("P1", "text the embedder rejects")));
            assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        }
    }

    private RankKit.Builder shop() {
        return RankKit.builder().applicationId("shop").embedder(TestEmbedder.shop()).clock(clock);
    }

    private List<Product> rankForShoeFan(ScoringStrategy strategy, List<Product> candidates) {
        try (RankKit kit = shop().scoringStrategy(strategy).build()) {
            index(kit, keyboard, mouse, shoes);
            await(kit.track("e1", "shoe-fan", shoes.sku(), Action.SAVE));
            return kit.rank("shoe-fan", candidates, Product::sku);
        }
    }

    private static void index(RankKit kit, Product... products) {
        for (Product product : products) {
            await(kit.indexItem(product.sku(), product.name()));
        }
    }

    private static void await(CompletionStage<?> stage) {
        stage.toCompletableFuture().join();
    }
}
