package io.github.linlance07.rankkit;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

/** Storage provider contract. Each RankKit instance owns its store. */
public interface RankStore extends AutoCloseable {
    record Context(String applicationId, int dimensions, Map<Action, Double> weights,
            Duration halfLife, Duration historyWindow, int historyLimit, Clock clock) {}

    @FunctionalInterface
    interface Factory {
        RankStore open(Context context);
    }

    record Snapshot(Profile profile, Map<String, float[]> items) {}

    /** Only operational failures should trigger a ranking fallback. */
    final class Unavailable extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public Unavailable(String message, Throwable cause) {
            super(message, cause);
        }
    }

    void put(String id, float[] unitVector);

    Map<String, float[]> items(List<String> ids);

    /** Atomically replace the complete user state; the transformation may be retried. */
    UserState update(String user, UnaryOperator<UserState> change);

    /** Read a profile and candidate vectors, refreshing expired history if necessary. */
    Snapshot read(String user, List<String> ids, UnaryOperator<UserState> refresh);

    @Override
    void close();
}
