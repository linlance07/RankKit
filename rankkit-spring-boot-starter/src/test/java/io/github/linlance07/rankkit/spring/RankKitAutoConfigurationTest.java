package io.github.linlance07.rankkit.spring;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankStore;
import io.github.linlance07.rankkit.kafka.KafkaRankKit;
import io.github.linlance07.rankkit.kafka.KafkaSettings;
import io.github.linlance07.rankkit.redis.RedisStorage;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

class RankKitAutoConfigurationTest {
    private final ApplicationContextRunner app = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(RankKitAutoConfiguration.class))
            .withPropertyValues("rankkit.application-id=shop")
            .withBean(Embedder.class, () -> new Embedder() {
                @Override public int dimensions() { return 1; }
                @Override public float[] embed(String text) { return new float[] {1}; }
            });

    @Test
    void localUsesCustomEmbedderAndWeightsWithoutInfrastructure() {
        app.withPropertyValues("rankkit.weights.cart=4").run(context -> {
            assertThat(context).hasSingleBean(RankKit.class).hasSingleBean(Embedder.class)
                    .doesNotHaveBean(KafkaSettings.class).doesNotHaveBean(RankStore.Factory.class);
            RankKit kit = context.getBean(RankKit.class);
            var registry = new SimpleMeterRegistry();
            context.getBean(MeterBinder.class).bindTo(registry);
            kit.rank("u", List.of("a"), id -> id);
            kit.indexItem("a", "abc").toCompletableFuture().join();
            kit.track("e", "u", "a", Action.of("cart")).toCompletableFuture().join();
            assertThat(kit.rankDetailed("u", List.of("a"), id -> id).scoredCount()).isOne();
            assertThat(registry.get("rankkit.rank").tag("outcome", "cold_start").functionCounter().count()).isOne();
            assertThat(registry.get("rankkit.rank").tag("outcome", "personalized").functionCounter().count()).isOne();
        });
    }

    @Test
    void missingServerAndInvalidWeightsFailStartup() {
        app.withPropertyValues("rankkit.mode=distributed").run(context -> assertThat(context).hasFailed());
        app.withPropertyValues("rankkit.weights.save=0").run(context -> assertThat(context).hasFailed());
    }

    @Test
    void explicitServersOverrideSpringWithoutLeakingCredentials() {
        app.withPropertyValues("rankkit.mode=distributed", "rankkit.redis.url=redis://127.0.0.1:1",
                "spring.data.redis.host=example.invalid", "spring.data.redis.password=not-used",
                "spring.kafka.bootstrap-servers=example.invalid:9092",
                "rankkit.kafka.bootstrap-servers=127.0.0.1:1").run(context -> {
            assertThat(context.getBean(RedisStorage.class).seeds().get(0).getHost()).isEqualTo("127.0.0.1");
            assertThat(context.getBean(KafkaSettings.class).properties().get("bootstrap.servers"))
                    .isEqualTo(List.of("127.0.0.1:1"));
        });
    }

    @Test
    void reusesTransportButNotApplicationConsumerConfiguration() {
        app.withPropertyValues("rankkit.mode=distributed", "spring.kafka.bootstrap-servers=127.0.0.1:1",
                "spring.kafka.consumer.group-id=orders", "spring.kafka.properties.group.id=business",
                "spring.data.redis.host=127.0.0.1", "spring.data.redis.port=1").run(context -> {
            assertThat(context.getBean(RankKit.class)).isInstanceOf(KafkaRankKit.class);
            assertThat(context.getBean(KafkaSettings.class).properties())
                    .containsKey("bootstrap.servers").doesNotContainKey("group.id");
            assertThat(context.getBean(RedisStorage.class).seeds().get(0).getPort()).isOne();
            assertThat(context.getBean(HealthIndicator.class).health().getStatus()).isEqualTo(Status.DOWN);
        });
    }
}
