package io.github.linlance07.rankkit.spring;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankStore;
import io.github.linlance07.rankkit.ScoringStrategy;
import io.github.linlance07.rankkit.kafka.KafkaRankKit;
import io.github.linlance07.rankkit.kafka.KafkaSettings;
import io.github.linlance07.rankkit.onnx.MiniLmEmbedder;
import io.github.linlance07.rankkit.redis.RedisStorage;
import io.lettuce.core.RedisException;
import io.lettuce.core.RedisURI;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.RedisProperties;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

@AutoConfiguration
@ConditionalOnMissingBean(RankKit.class)
@EnableConfigurationProperties(RankKitProperties.class)
public class RankKitAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean(Embedder.class)
    Embedder rankKitEmbedder(RankKitProperties config) {
        return new MiniLmEmbedder(config.modelDir());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(name = "rankkit.mode", havingValue = "distributed")
    KafkaSettings rankKitKafkaSettings(Environment environment, RankKitProperties config,
            ObjectProvider<SslBundles> bundles) {
        String prefix = environment.containsProperty("rankkit.kafka.bootstrap-servers")
                ? "rankkit.kafka" : "spring.kafka";
        Binder binder = Binder.get(environment);
        var brokers = binder.bind(prefix + ".bootstrap-servers", Bindable.listOf(String.class))
                .orElse(List.of());
        if (brokers.isEmpty() || brokers.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException("Distributed mode requires " + prefix + ".bootstrap-servers");
        }
        var transport = new HashMap<String, Object>();
        transport.put("bootstrap.servers", brokers);
        binder.bind(prefix + ".ssl", KafkaProperties.Ssl.class)
                .ifBound(ssl -> transport.putAll(ssl.buildProperties(bundles.getIfAvailable())));
        binder.bind(prefix + ".security.protocol", String.class)
                .ifBound(protocol -> transport.put("security.protocol", protocol));
        binder.bind(prefix + ".properties", Bindable.mapOf(String.class, String.class))
                .ifBound(props -> props.forEach((key, value) -> {
                    if (key.startsWith("security.") || key.startsWith("ssl.") || key.startsWith("sasl.")) {
                        transport.put(key, value);
                    }
                }));
        return new KafkaSettings(transport, config.namespace(), config.partitions(), config.replicas(),
                config.createTopics(), config.missingItemTimeout());
    }

    @Bean
    @ConditionalOnMissingBean(RankStore.Factory.class)
    @ConditionalOnProperty(name = "rankkit.mode", havingValue = "distributed")
    RedisStorage rankKitStorage(Environment environment, RankKitProperties config) {
        Binder binder = Binder.get(environment);
        var supplied = binder.bind("rankkit.redis", RedisProperties.class);
        String prefix = supplied.isBound() ? "rankkit.redis" : "spring.data.redis";
        RedisProperties redis = binder.bind(prefix, RedisProperties.class)
                .orElseThrow(() -> new IllegalArgumentException("Distributed mode requires " + prefix + ".url or host"));
        List<RedisURI> servers;
        boolean cluster = false;
        if (StringUtils.hasText(redis.getUrl())) {
            servers = List.of(RedisURI.create(redis.getUrl()));
        } else if (redis.getCluster() != null) {
            cluster = true;
            servers = redis.getCluster().getNodes().stream().map(node ->
                    credentials(RedisURI.builder(RedisURI.create("redis://" + node)), redis).build()).toList();
        } else if (redis.getSentinel() != null) {
            var sentinel = redis.getSentinel();
            var builder = RedisURI.builder().withSentinelMasterId(sentinel.getMaster());
            for (String node : sentinel.getNodes()) {
                var server = RedisURI.builder(RedisURI.create("redis://" + node)).withSsl(redis.getSsl().isEnabled());
                authenticate(server, sentinel.getUsername(), sentinel.getPassword());
                builder.withSentinel(server.build());
            }
            servers = List.of(credentials(builder, redis).build());
        } else {
            if (!environment.containsProperty(prefix + ".host") || !StringUtils.hasText(redis.getHost())) {
                throw new IllegalArgumentException("Distributed mode requires " + prefix + ".host");
            }
            servers = List.of(credentials(RedisURI.Builder.redis(redis.getHost(), redis.getPort()), redis).build());
        }
        return new RedisStorage(servers, cluster, config.namespace(),
                config.generation() + ":" + config.modelVersion(), config.timeout());
    }

    private static RedisURI.Builder credentials(RedisURI.Builder builder, RedisProperties redis) {
        authenticate(builder, redis.getUsername(), redis.getPassword());
        return builder.withSsl(redis.getSsl().isEnabled()).withDatabase(redis.getDatabase());
    }

    private static void authenticate(RedisURI.Builder builder, String username, String password) {
        if (StringUtils.hasText(username)) {
            if (password == null) {
                throw new IllegalArgumentException("Redis username requires a password");
            }
            builder.withAuthentication(username, password);
        } else if (password != null) {
            builder.withPassword((CharSequence) password);
        }
    }

    @Bean(destroyMethod = "close")
    RankKit rankKit(RankKitProperties config, Embedder embedder, ObjectProvider<ScoringStrategy> scoring,
            ObjectProvider<RankStore.Factory> storage, ObjectProvider<KafkaSettings> kafka) {
        var builder = RankKit.builder().applicationId(config.applicationId()).embedder(embedder)
                .halfLife(config.halfLife()).historyWindow(config.historyWindow())
                .historyLimit(config.historyLimit()).missingItemTimeout(config.missingItemTimeout());
        config.weights().forEach((key, weight) -> builder.weight(Action.of(key), weight));
        scoring.ifAvailable(builder::scoringStrategy);
        if (config.mode() == RankKitProperties.Mode.LOCAL) {
            return builder.build();
        }
        var settings = kafka.getObject();
        RankKit projection = builder.storage(storage.getObject()).build();
        try {
            return new KafkaRankKit(projection, settings, config.generation());
        } catch (RuntimeException failure) {
            projection.close();
            throw failure;
        }
    }

    @Bean
    MeterBinder rankKitMetrics(RankKit kit) {
        return registry -> {
            FunctionCounter.builder("rankkit.rank", kit, k -> k.stats().personalized())
                    .tag("outcome", "personalized").register(registry);
            FunctionCounter.builder("rankkit.rank", kit, k -> k.stats().coldStarts())
                    .tag("outcome", "cold_start").register(registry);
            FunctionCounter.builder("rankkit.rank", kit, k -> k.stats().storageFallbacks())
                    .tag("outcome", "storage_unavailable").register(registry);
            FunctionCounter.builder("rankkit.writes.failed", kit, k -> k.stats().failedWrites()).register(registry);
            FunctionCounter.builder("rankkit.kafka.retries", kit, k -> k.stats().retries()).register(registry);
            FunctionCounter.builder("rankkit.kafka.dead.letters", kit, k -> k.stats().deadLetters()).register(registry);
            FunctionCounter.builder("rankkit.storage.bytes", kit, k -> k.stats().rankingBytesRead()).register(registry);
            registry.gauge("rankkit.queue.depth", kit, k -> k.stats().queueDepth());
            registry.gauge("rankkit.pending", kit, k -> k.stats().pendingItems());
        };
    }

    @Bean
    @ConditionalOnMissingBean(name = "rankKitHealthIndicator")
    HealthIndicator rankKitHealthIndicator(RankKit rankKit) {
        return () -> {
            if (!(rankKit instanceof KafkaRankKit distributed)) {
                return Health.up().withDetail("mode", "local").build();
            }
            Health.Builder result = Health.up();
            try {
                distributed.isIndexed("health");
                result.withDetail("redis", "UP");
            } catch (RedisException | RankStore.Unavailable unavailable) {
                result.down().withDetail("redis", "DOWN");
            }
            var ready = distributed.ready().toCompletableFuture();
            if (!ready.isDone() || ready.isCompletedExceptionally()) {
                return result.down().withDetail("kafka", "NOT_READY").build();
            }
            try {
                return result.withDetail("lag", distributed.lag()).withDetail("kafka", "UP").build();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return result.down().withDetail("kafka", "INTERRUPTED").build();
            } catch (ExecutionException unavailable) {
                return result.down().withDetail("kafka", "DOWN").build();
            }
        };
    }
}
