package io.github.linlance07.rankkit;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

final class DefaultRankKit implements RankKit {

    private final String applicationId;
    private volatile boolean closed;

    DefaultRankKit(String applicationId) {
        this.applicationId = requireId(applicationId, "applicationId");
    }

    @Override
    public <T> List<T> rank(String userId, List<T> candidates, Function<? super T, String> itemId) {
        requireId(userId, "userId");
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(itemId, "itemId");
        if (closed) {
            throw new IllegalStateException("RankKit for application '" + applicationId + "' is closed");
        }

        List<T> ranked = new ArrayList<>(candidates);
        for (int i = 0; i < ranked.size(); i++) {
            T candidate = ranked.get(i);
            if (candidate == null) {
                throw new IllegalArgumentException("candidates[" + i + "] is null");
            }
            String id = itemId.apply(candidate);
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("ID of candidates[" + i + "] is null or blank");
            }
        }
        // No user profiles exist yet, so every user is a cold start and keeps the original order.
        return Collections.unmodifiableList(ranked);
    }

    @Override
    public void close() {
        closed = true;
    }

    private static String requireId(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
