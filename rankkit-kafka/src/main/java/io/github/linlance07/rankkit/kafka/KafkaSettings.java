package io.github.linlance07.rankkit.kafka;

import java.time.Duration;
import java.util.Map;

/** Kafka client properties may include transport and authentication settings. */
public record KafkaSettings(Map<String, Object> properties, String prefix, int partitions,
        short replicas, boolean createTopics, Duration itemWait) {
    public KafkaSettings {
        properties = Map.copyOf(properties);
        if (!properties.containsKey("bootstrap.servers") || properties.get("bootstrap.servers").toString().isBlank()) {
            throw new IllegalArgumentException("Kafka bootstrap.servers is required");
        }
        if (!prefix.matches("[a-zA-Z0-9_-]+") || partitions < 1 || replicas < 1
                || itemWait.isNegative() || itemWait.isZero() || itemWait.compareTo(Duration.ofMinutes(1)) > 0) {
            throw new IllegalArgumentException("Invalid Kafka prefix, partition count, replication or item wait");
        }
    }

    public KafkaSettings(Map<String, Object> properties) {
        this(properties, "rankkit", 3, (short) 1, true, Duration.ofSeconds(10));
    }

    @Override
    public String toString() {
        return "KafkaSettings[prefix=" + prefix + ", partitions=" + partitions + "]";
    }
}
