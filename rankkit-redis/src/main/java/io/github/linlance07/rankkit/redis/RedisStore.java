package io.github.linlance07.rankkit.redis;

import io.github.linlance07.rankkit.RankStore;
import io.github.linlance07.rankkit.UserState;
import io.lettuce.core.AbstractRedisClient;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.KeyValue;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisCommandExecutionException;
import io.lettuce.core.RedisConnectionException;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.sync.RedisClusterCommands;
import io.lettuce.core.codec.ByteArrayCodec;
import io.lettuce.core.codec.RedisCodec;
import io.lettuce.core.codec.StringCodec;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.UnaryOperator;

final class RedisStore implements RankStore {
    // One user key contains history, deduplication and profile. No cross-slot transaction.
    private static final String COMPARE_AND_SET = """
            local old = redis.call('GET', KEYS[1])
            if old == '' then return 0 end
            if (old or '') ~= ARGV[1] then return 0 end
            if ARGV[2] == '' then
              redis.call('DEL', KEYS[1])
            else
              redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
            end
            return 1
            """;
    private static final byte[] EMPTY = new byte[0];
    private static final RedisCodec<String, byte[]> CODEC = RedisCodec.of(StringCodec.UTF8, ByteArrayCodec.INSTANCE);
    private final Context context;
    private final StateCodec codec;
    private final String prefix;
    private final Duration timeout;
    private final AbstractRedisClient client;
    private final LongAdder bytesRead = new LongAdder();
    private final ThreadPoolExecutor reads = new ThreadPoolExecutor(2, 2, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(32), task -> {
                Thread thread = new Thread(task, "rankkit-redis-read");
                thread.setDaemon(true);
                return thread;
            });
    private RedisClusterCommands<String, byte[]> commands;

    RedisStore(RedisStorage config, Context context) {
        this.context = context;
        if (!context.applicationId().matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Redis application ID must match [a-zA-Z0-9._-]+");
        }
        codec = new StateCodec(config.modelVersion(), context);
        prefix = config.namespace() + ":" + context.applicationId() + ":" + codec.generation() + ":";
        timeout = config.timeout();
        var seeds = config.seeds().stream().map(uri -> withTimeout(uri, timeout)).toList();
        SocketOptions socket = SocketOptions.builder().connectTimeout(timeout).build();
        if (config.cluster()) {
            RedisClusterClient cluster = RedisClusterClient.create(seeds);
            // Cluster opens per-slot connections lazily; rejecting disconnected commands
            // also rejects the first request to a healthy node.
            cluster.setOptions(ClusterClientOptions.builder().socketOptions(socket)
                    .requestQueueSize(64).timeoutOptions(TimeoutOptions.enabled(timeout)).build());
            client = cluster;
        } else {
            RedisClient standalone = RedisClient.create(seeds.get(0));
            standalone.setOptions(ClientOptions.builder().socketOptions(socket)
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS).build());
            client = standalone;
        }
        // Initialize Netty and the first connection outside the first ranking request.
        try {
            commands();
        } catch (RedisConnectionException unavailable) {
            System.getLogger(RedisStore.class.getName()).log(System.Logger.Level.WARNING,
                    "Redis connection unavailable at startup; will retry on access");
        }
    }

    static RedisURI withTimeout(RedisURI source, Duration timeout) {
        RedisURI.Builder builder = RedisURI.builder(source).withTimeout(timeout);
        // Lettuce's copy builder omits Sentinel discovery information.
        if (!source.getSentinels().isEmpty()) {
            builder.withSentinelMasterId(source.getSentinelMasterId());
            for (RedisURI sentinel : source.getSentinels()) {
                builder.withSentinel(RedisURI.builder(sentinel).withTimeout(timeout).build());
            }
        }
        return builder.build();
    }

    private synchronized RedisClusterCommands<String, byte[]> commands() {
        if (commands == null) {
            if (client instanceof RedisClusterClient cluster) {
                var connection = cluster.connect(CODEC);
                connection.setTimeout(timeout);
                commands = connection.sync();
            } else {
                var connection = ((RedisClient) client).connect(CODEC);
                connection.setTimeout(timeout);
                commands = connection.sync();
            }
        }
        return commands;
    }

    @Override
    public boolean isEmpty() {
        ScanCursor cursor = ScanCursor.INITIAL;
        do {
            var batch = commands().scan(cursor, ScanArgs.Builder.matches(prefix + "*"));
            if (!batch.getKeys().isEmpty()) {
                return false;
            }
            cursor = batch;
        } while (!cursor.isFinished());
        return true;
    }

    @Override public boolean removed(String id) {
        return commands().exists(prefix + "removed:" + id) != 0;
    }

    @Override public boolean erased(String user) {
        byte[] value = commands().get(prefix + "user:" + user);
        return value != null && value.length == 0;
    }

    @Override public void erase(String user) {
        commands().set(prefix + "user:" + user, EMPTY);
    }

    @Override
    public void remove(String id, UnaryOperator<UserState> purge) {
        var redis = commands();
        redis.set(prefix + "removed:" + id, EMPTY);
        redis.del(prefix + "item:" + id);
        // Restrict SCAN to this generation and compare untrusted item IDs literally.
        scan("item:", key -> {
            if (key.startsWith(RankStore.revisionPrefix(id))) {
                redis.del(prefix + "item:" + key);
            }
        });
        scan("user:", user -> update(user, purge));
    }

    private void scan(String kind, java.util.function.Consumer<String> action) {
        String start = prefix + kind;
        ScanCursor cursor = ScanCursor.INITIAL;
        do {
            var batch = commands().scan(cursor, ScanArgs.Builder.matches(start + "*").limit(100));
            batch.getKeys().forEach(key -> action.accept(key.substring(start.length())));
            cursor = batch;
        } while (!cursor.isFinished());
    }

    @Override
    public void put(String id, float[] unitVector) {
        commands().set(prefix + "item:" + id, codec.vector(unitVector));
    }

    @Override
    public Map<String, float[]> items(List<String> ids) {
        String[] keys = ids.stream().map(id -> prefix + "item:" + id).toArray(String[]::new);
        return decode(ids, commands().mget(keys));
    }

    private Map<String, float[]> decode(List<String> ids, List<KeyValue<String, byte[]>> values) {
        Map<String, float[]> result = new HashMap<>();
        for (int i = 0; i < ids.size(); i++) {
            if (values.get(i).hasValue()) {
                result.put(ids.get(i), codec.vector(values.get(i).getValue()));
            }
        }
        return result;
    }

    @Override
    public UserState update(String user, UnaryOperator<UserState> change) {
        String key = prefix + "user:" + user;
        var redis = commands();
        for (int attempt = 0; attempt < 16; attempt++) {
            byte[] previous = redis.get(key);
            if (previous != null && previous.length == 0) {
                return null;
            }
            UserState current = codec.state(user, previous);
            UserState next = change.apply(current);
            if (current == next) {
                return current;
            }
            long ttl = 0;
            if (next != null) {
                var history = next.history();
                var expiry = history.get(history.size() - 1).occurredAt().plus(context.historyWindow());
                ttl = Math.max(1, Duration.between(context.clock().instant(), expiry).toMillis() + 1);
            }
            Long applied = redis.eval(COMPARE_AND_SET, ScriptOutputType.INTEGER, new String[] {key},
                    previous == null ? EMPTY : previous, next == null ? EMPTY : codec.state(next),
                    Long.toString(ttl).getBytes(StandardCharsets.US_ASCII));
            if (applied == 1) {
                return next;
            }
        }
        throw new Unavailable("Concurrent profile update retry limit reached", null);
    }

    @Override
    public Snapshot read(String user, List<String> ids, UnaryOperator<UserState> refresh) {
        if (ids.size() > 1000) {
            throw new IllegalArgumentException("Redis ranking supports at most 1000 candidates");
        }
        long start = System.nanoTime();
        try {
            var task = reads.submit(() -> snapshot(user, ids, refresh));
            try {
                return task.get(timeout.toNanos() - (System.nanoTime() - start), TimeUnit.NANOSECONDS);
            } finally {
                task.cancel(false);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new Unavailable("Interrupted Redis read", e);
        } catch (RejectedExecutionException | TimeoutException e) {
            throw new Unavailable("Redis read overloaded or timed out", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RedisException && !(cause instanceof RedisCommandExecutionException)) {
                throw new Unavailable("Redis read failed", cause);
            }
            if (cause instanceof RuntimeException failure) {
                throw failure;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw new IllegalStateException(cause);
        }
    }

    @Override public long rankingBytesRead() { return bytesRead.sum(); }

    private Snapshot snapshot(String user, List<String> ids, UnaryOperator<UserState> refresh) {
        String[] keys = new String[ids.size() + 1];
        keys[0] = prefix + "user:" + user;
        for (int i = 0; i < ids.size(); i++) {
            keys[i + 1] = prefix + "item:" + ids.get(i);
        }
        var batch = commands().mget(keys);
        long bytes = 0;
        for (var value : batch) {
            if (value.hasValue()) {
                bytes += value.getValue().length;
            }
        }
        bytesRead.add(bytes);
        UserState state = codec.state(user, batch.get(0).getValueOrElse(null));
        if (state != null && Duration.between(state.oldestActivity(), context.clock().instant())
                .compareTo(context.historyWindow()) > 0) {
            state = update(user, current -> current == null ? null : refresh.apply(current));
        }
        return state == null ? new Snapshot(null, Map.of())
                : new Snapshot(state.profile(), decode(ids, batch.subList(1, batch.size())));
    }

    @Override
    public void close() {
        reads.shutdown();
        try {
            if (!reads.awaitTermination(timeout.toMillis() + 100, TimeUnit.MILLISECONDS)) {
                reads.shutdownNow();
            }
        } catch (InterruptedException interrupted) {
            reads.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            client.shutdown(0, 2, TimeUnit.SECONDS);
        }
    }
}
