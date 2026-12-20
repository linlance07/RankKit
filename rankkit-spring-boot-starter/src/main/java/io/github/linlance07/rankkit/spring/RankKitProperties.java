package io.github.linlance07.rankkit.spring;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("rankkit")
public record RankKitProperties(
        String applicationId,
        @DefaultValue("local") Mode mode,
        Path modelDir,
        @DefaultValue("minilm-l6-v2") String modelVersion,
        @DefaultValue("v1") String generation,
        @DefaultValue("rankkit") String namespace,
        Map<String, Double> weights,
        @DefaultValue("14d") Duration halfLife,
        @DefaultValue("90d") Duration historyWindow,
        @DefaultValue("100") int historyLimit,
        @DefaultValue("1m") Duration missingItemTimeout,
        @DefaultValue("250ms") Duration timeout,
        @DefaultValue("3") int partitions,
        @DefaultValue("1") short replicas,
        @DefaultValue("true") boolean createTopics) {
    public enum Mode { LOCAL, DISTRIBUTED }

    public RankKitProperties {
        if (applicationId == null || !applicationId.matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("rankkit.application-id is required; use letters, digits, . _ or -");
        }
        if (!generation.matches("[a-zA-Z0-9_-]+") || !namespace.matches("[a-zA-Z0-9_-]+")
                || modelVersion.isBlank()) {
            throw new IllegalArgumentException("Invalid rankkit.generation, namespace or model-version");
        }
        weights = weights == null ? Map.of() : Map.copyOf(weights);
    }
}
