package io.github.linlance07.rankkit;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class MemoryStore implements RankStore {
    private final Context context;
    private final Map<String, float[]> vectors = new ConcurrentHashMap<>();
    private final Map<String, UserState> users = new ConcurrentHashMap<>();

    @Override
    public void put(String id, float[] vector) {
        vectors.put(id, vector);
    }

    @Override
    public Map<String, float[]> items(List<String> ids) {
        Map<String, float[]> result = new HashMap<>();
        for (String id : ids) {
            float[] vector = vectors.get(id);
            if (vector != null) {
                result.put(id, vector);
            }
        }
        return result;
    }

    @Override
    public UserState update(String user, UnaryOperator<UserState> change) {
        return users.compute(user, (id, state) -> change.apply(state));
    }

    @Override
    public Snapshot read(String user, List<String> ids, UnaryOperator<UserState> refresh) {
        UserState state = users.get(user);
        if (state != null && Duration.between(state.oldestActivity(), context.clock().instant())
                .compareTo(context.historyWindow()) > 0) {
            state = users.computeIfPresent(user, (id, current) -> refresh.apply(current));
        }
        return new Snapshot(state == null ? null : state.profile(), vectors);
    }

    @Override
    public void close() {
        users.clear();
        vectors.clear();
    }
}
