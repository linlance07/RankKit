package io.github.linlance07.rankkit.redis;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankStore;
import java.time.Clock;
import java.time.Duration;
import java.util.Map;
import org.junit.jupiter.api.Test;

class StateCodecTest {
    @Test
    void incompatibleModelOrDimensionIsNotATransientOutage() {
        StateCodec original = new StateCodec("v1", context(2));
        float[] vector = {0.6f, -0.8f};
        byte[] encoded = original.vector(vector);
        assertArrayEquals(vector, original.vector(encoded));
        assertThrows(IllegalStateException.class, () -> new StateCodec("v2", context(2)).vector(encoded));
        assertThrows(IllegalStateException.class, () -> new StateCodec("v1", context(3)).vector(encoded));
    }

    private RankStore.Context context(int dimensions) {
        return new RankStore.Context("shop", dimensions, Map.of(Action.VIEW, 1.0),
                Duration.ofDays(1), Duration.ofDays(10), 10, Clock.systemUTC());
    }
}
