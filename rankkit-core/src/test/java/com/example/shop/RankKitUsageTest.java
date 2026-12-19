package com.example.shop;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Lives outside RankKit's package so it can only use the public API, like an application. */
class RankKitUsageTest {

    private final Product keyboard = new Product("P101", "Mechanical Gaming Keyboard");
    private final Product mouse = new Product("P102", "Wireless Gaming Mouse");
    private final Product shoes = new Product("P103", "Running Shoes");

    private static RankKit.Builder shop() {
        return RankKit.builder().applicationId("shop").embedder(TestEmbedder.shop());
    }

    @Test
    void newUserGetsTheSameObjectsInTheApplicationsOrder() {
        try (RankKit rankKit = shop().build()) {
            List<Product> candidates = new ArrayList<>(List.of(shoes, keyboard, mouse, keyboard));
            List<Product> original = List.copyOf(candidates);

            List<Product> ranked = rankKit.rank("user-42", candidates, Product::sku);

            assertEquals(original, candidates, "input must not change");
            assertNotSame(candidates, ranked);
            assertEquals(original.size(), ranked.size());
            for (int i = 0; i < original.size(); i++) {
                assertSame(original.get(i), ranked.get(i), "position " + i);
            }
            assertThrows(UnsupportedOperationException.class, () -> ranked.add(mouse));

            assertEquals(List.of(shoes, mouse), rankKit.rank("user-42", List.of(shoes, mouse), Product::sku));
            assertEquals(List.of(), rankKit.rank("user-42", List.<Product>of(), Product::sku));
        }
    }

    @Test
    void invalidInputFailsInsteadOfFallingBack() {
        try (RankKit rankKit = shop().build()) {
            List<Product> candidates = List.of(shoes);

            assertThrows(NullPointerException.class, () -> rankKit.rank(null, candidates, Product::sku));
            assertThrows(IllegalArgumentException.class, () -> rankKit.rank(" ", candidates, Product::sku));
            assertThrows(NullPointerException.class, () -> rankKit.rank("user-42", null, Product::sku));
            assertThrows(NullPointerException.class, () -> rankKit.rank("user-42", candidates, null));
            assertThrows(IllegalArgumentException.class,
                    () -> rankKit.rank("user-42", Arrays.asList(shoes, null), Product::sku));
            assertThrows(IllegalArgumentException.class, () -> rankKit.rank("user-42", candidates, p -> null));
            assertThrows(IllegalArgumentException.class,
                    () -> rankKit.rank("user-42", List.of(new Product(" ", "Unlabelled")), Product::sku));

            assertThrows(IllegalArgumentException.class, () -> rankKit.indexItem(" ", shoes.name()));
            assertThrows(IllegalArgumentException.class, () -> rankKit.indexItem(shoes.sku(), " "));
            assertThrows(IllegalArgumentException.class, () -> rankKit.track(" ", "user-42", shoes.sku(), Action.VIEW));
            assertThrows(NullPointerException.class, () -> rankKit.track("e1", "user-42", shoes.sku(), null));
        }
    }

    @Test
    void applicationIdAndEmbedderAreRequired() {
        assertThrows(NullPointerException.class, () -> RankKit.builder().embedder(TestEmbedder.shop()).build());
        assertThrows(IllegalArgumentException.class, () -> shop().applicationId(" ").build());
        assertThrows(NullPointerException.class, () -> RankKit.builder().applicationId("shop").build());
    }

    @Test
    void closedInstanceRejectsCalls() {
        RankKit rankKit = shop().build();
        rankKit.close();
        rankKit.close();

        assertThrows(IllegalStateException.class, () -> rankKit.rank("user-42", List.of(shoes), Product::sku));
        assertThrows(IllegalStateException.class, () -> rankKit.indexItem(shoes.sku(), shoes.name()));
        assertThrows(IllegalStateException.class, () -> rankKit.track("e1", "user-42", shoes.sku(), Action.VIEW));
    }
}
