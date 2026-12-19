package io.github.linlance07.rankkit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ProfileTest {

    private static final Instant NOW = Instant.parse("2026-12-18T12:00:00Z");
    private static final Map<String, float[]> UNIT_VECTORS =
            Map.of("keyboard", new float[] {1, 0}, "shoes", new float[] {0, 1});

    @Test
    void sumsWeightedItemVectors() {
        Profile profile = compute(
                interaction("e1", "shoes", Action.SAVE, NOW),
                interaction("e2", "keyboard", Action.VIEW, NOW));
        assertArrayEquals(new float[] {1, 3}, profile.vector());

        profile = compute(
                interaction("e1", "shoes", Action.SAVE, NOW),
                interaction("e2", "keyboard", Action.VIEW, NOW),
                interaction("e3", "keyboard", Action.SAVE, NOW));
        assertArrayEquals(new float[] {4, 3}, profile.vector());
        assertEquals(5, profile.norm(), 1e-9);
        assertEquals(0.8, profile.similarity(new float[] {1, 0}), 1e-9);
    }

    @Test
    void halvesInfluenceEveryHalfLife() {
        Profile profile = compute(
                interaction("e1", "shoes", Action.SAVE, NOW.minus(Duration.ofDays(28))),
                interaction("e2", "keyboard", Action.VIEW, NOW));
        assertArrayEquals(new float[] {1, 0.75f}, profile.vector(), 1e-6f);
    }

    @Test
    void interestsThatNearlyCancelOutHaveNoDirection() {
        Map<String, float[]> opposites = Map.of("left", new float[] {1, 0}, "right", new float[] {-1, 1e-7f});
        Profile profile = Profile.compute(
                List.of(interaction("e1", "left", Action.VIEW, NOW), interaction("e2", "right", Action.VIEW, NOW)),
                opposites::get, Map.of(Action.VIEW, 1.0), Duration.ofDays(14), NOW, 2);
        assertFalse(profile.usable());
    }

    private static Profile compute(Interaction... history) {
        return Profile.compute(List.of(history), UNIT_VECTORS::get,
                Map.of(Action.VIEW, 1.0, Action.SAVE, 3.0), Duration.ofDays(14), NOW, 2);
    }

    private static Interaction interaction(String eventId, String itemId, Action action, Instant at) {
        return new Interaction(eventId, "user-42", itemId, action, at);
    }
}
