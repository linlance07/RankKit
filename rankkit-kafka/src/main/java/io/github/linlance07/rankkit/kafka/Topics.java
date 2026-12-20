package io.github.linlance07.rankkit.kafka;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.errors.TopicExistsException;

record Topics(String base) {
    private static final Map<String, String> RETENTION =
            Map.of("cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1");

    String items() { return base + ".items"; }
    String events() { return base + ".interactions"; }
    String dead() { return base + ".dead-letter"; }

    String group(String generation, String topic) {
        return base + "." + generation + (topic.equals(items()) ? ".catalog" : ".events");
    }

    long lag(Admin admin, String generation, int partitions, List<String> names)
            throws ExecutionException, InterruptedException {
        Map<TopicPartition, OffsetSpec> requests = new HashMap<>();
        for (String topic : names) {
            for (int i = 0; i < partitions; i++) {
                requests.put(new TopicPartition(topic, i), OffsetSpec.latest());
            }
        }
        var ends = admin.listOffsets(requests).all().get();
        long behind = 0;
        for (String topic : names) {
            var offsets = admin.listConsumerGroupOffsets(group(generation, topic))
                    .partitionsToOffsetAndMetadata().get();
            for (int i = 0; i < partitions; i++) {
                TopicPartition partition = new TopicPartition(topic, i);
                var applied = offsets.get(partition);
                behind += Math.max(0, ends.get(partition).offset() - (applied == null ? 0 : applied.offset()));
            }
        }
        return behind;
    }

    void requireCompleteLog(Admin admin, String generation, int partitions)
            throws ExecutionException, InterruptedException {
        Map<TopicPartition, OffsetSpec> starts = new HashMap<>();
        for (String topic : List.of(items(), events())) {
            var committed = admin.listConsumerGroupOffsets(group(generation, topic))
                    .partitionsToOffsetAndMetadata().get();
            if (!committed.isEmpty()) {
                throw new IllegalStateException("Rebuild requires an unused consumer generation");
            }
            for (int i = 0; i < partitions; i++) {
                starts.put(new TopicPartition(topic, i), OffsetSpec.earliest());
            }
        }
        for (var entry : admin.listOffsets(starts).all().get().entrySet()) {
            if (entry.getValue().offset() != 0) {
                throw new IllegalStateException("Incomplete history for " + entry.getKey());
            }
        }
    }

    void ensure(Admin admin, KafkaSettings settings) throws InterruptedException, ExecutionException {
        List<String> names = List.of(items(), events(), dead());
        if (settings.createTopics()) {
            var creation = admin.createTopics(names.stream().map(name ->
                    new NewTopic(name, settings.partitions(), settings.replicas()).configs(RETENTION)).toList());
            for (var future : creation.values().values()) {
                try {
                    future.get();
                } catch (ExecutionException failure) {
                    if (!(failure.getCause() instanceof TopicExistsException
                            || failure.getCause() instanceof TopicAuthorizationException)) {
                        throw failure;
                    }
                }
            }
        }
        var descriptions = admin.describeTopics(names).allTopicNames().get();
        var resources = names.stream().map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name)).toList();
        var configs = admin.describeConfigs(resources).all().get();
        for (var resource : resources) {
            var partitions = descriptions.get(resource.name()).partitions();
            var config = configs.get(resource);
            if (partitions.size() != settings.partitions()
                    || partitions.stream().anyMatch(p -> p.replicas().size() < settings.replicas())
                    || RETENTION.entrySet().stream().anyMatch(e -> !e.getValue().equals(config.get(e.getKey()).value()))) {
                throw new IllegalStateException(resource.name() + " requires " + settings.partitions()
                        + " partitions, at least " + settings.replicas() + " replicas and " + RETENTION);
            }
        }
    }
}
