package io.github.linlance07.rankkit.redis;

import io.github.linlance07.rankkit.RankStore;
import io.lettuce.core.RedisURI;
import java.time.Duration;
import java.util.List;

/** Connection settings for shared ranking state. Use RedisURI for credentials, TLS and Sentinel. */
public record RedisStorage(List<RedisURI> seeds, boolean cluster, String namespace,
        String modelVersion, Duration timeout) implements RankStore.Factory {
    public RedisStorage {
        seeds = List.copyOf(seeds);
        if (seeds.isEmpty() || (!cluster && seeds.size() != 1)) {
            throw new IllegalArgumentException("Supply one Redis or Sentinel URI, or cluster seeds");
        }
        if (!namespace.matches("[a-zA-Z0-9._-]+") || modelVersion.isBlank()) {
            throw new IllegalArgumentException("Invalid Redis namespace or empty model version");
        }
        if (timeout.toMillis() < 1 || timeout.compareTo(Duration.ofSeconds(30)) > 0) {
            throw new IllegalArgumentException("Redis timeout must be between 1 ms and 30 s");
        }
    }

    public RedisStorage(RedisURI server, String modelVersion, Duration timeout) {
        this(List.of(server), false, "rankkit", modelVersion, timeout);
    }

    @Override
    public RankStore open(RankStore.Context context) {
        return new RedisStore(this, context);
    }
}
