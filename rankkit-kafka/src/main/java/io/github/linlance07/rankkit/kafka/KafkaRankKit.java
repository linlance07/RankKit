package io.github.linlance07.rankkit.kafka;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import io.github.linlance07.rankkit.RankStats;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/** Durable writes with independent catalog and interaction consumers. Owns the supplied projection. */
public final class KafkaRankKit implements RankKit {
    private static final System.Logger LOG = System.getLogger(KafkaRankKit.class.getName());
    private final RankKit projection;
    private final KafkaSettings settings;
    private final Topics topics;
    private final String generation;
    private final Admin admin;
    private final KafkaProducer<String, byte[]> producer;
    private final ExecutorService workers = Executors.newFixedThreadPool(2, task -> {
        Thread thread = new Thread(task, "rankkit-kafka");
        thread.setDaemon(true);
        return thread;
    });
    private final CompletableFuture<Void> ready = new CompletableFuture<>();
    private final LongAdder retries = new LongAdder();
    private final LongAdder deadLetters = new LongAdder();
    private final LongAdder rejectedWrites = new LongAdder();
    private volatile boolean closed;

    public KafkaRankKit(RankKit projection, KafkaSettings settings, String generation) {
        this(projection, settings, generation, false);
    }

    private KafkaRankKit(RankKit projection, KafkaSettings settings, String generation, boolean rebuilding) {
        this.projection = projection;
        this.settings = settings;
        if (!generation.matches("[a-zA-Z0-9_-]+") || !applicationId().matches("[a-zA-Z0-9._-]+")) {
            throw new IllegalArgumentException("Invalid application or generation name");
        }
        topics = new Topics(settings.prefix() + "." + applicationId());
        this.generation = generation;
        var props = new HashMap<>(settings.properties());
        props.putIfAbsent("request.timeout.ms", 3000);
        props.putIfAbsent("default.api.timeout.ms", 10000);
        props.putIfAbsent("max.block.ms", 3000);
        props.putIfAbsent("delivery.timeout.ms", 15000);
        props.put("acks", "all");
        props.put("enable.idempotence", true);
        producer = new KafkaProducer<>(props, new StringSerializer(), new ByteArraySerializer());
        try {
            admin = Admin.create(props);
        } catch (RuntimeException invalid) {
            producer.close(Duration.ZERO);
            throw invalid;
        }
        workers.execute(() -> initialize(rebuilding));
    }

    KafkaRankKit standby(RankKit empty, String name) {
        if (generation.equals(name) || !empty.applicationId().equals(applicationId()) || !empty.isEmpty()) {
            throw new IllegalArgumentException("Use a fresh generation for the same application");
        }
        var replay = new KafkaSettings(settings.properties(), settings.prefix(), settings.partitions(),
                settings.replicas(), false, settings.itemWait());
        return new KafkaRankKit(empty, replay, name, true);
    }

    private void initialize(boolean rebuilding) {
        while (!closed) {
            try {
                topics.ensure(admin, settings);
                if (rebuilding) {
                    topics.requireCompleteLog(admin, generation, settings.partitions());
                }
                workers.execute(() -> consume(topics.items()));
                if (rebuilding) {
                    while (!closed && topics.lag(admin, generation, settings.partitions(), List.of(topics.items())) > 0) {
                        Thread.sleep(100);
                    }
                }
                ready.complete(null);
                consume(topics.events());
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException failure) {
                if (rebuilding || !(failure.getCause() instanceof org.apache.kafka.common.errors.RetriableException)) {
                    ready.completeExceptionally(failure.getCause());
                    LOG.log(System.Logger.Level.ERROR, "Kafka topic setup failed: {0}",
                            failure.getCause().getClass().getSimpleName());
                    return;
                }
                retry(failure.getCause());
            } catch (RuntimeException invalid) {
                ready.completeExceptionally(invalid);
                LOG.log(System.Logger.Level.ERROR, "Kafka initialization failed: {0}", invalid.getMessage());
                return;
            }
        }
    }

    /** Completes after the broker has acknowledged the topic configuration. */
    public CompletionStage<Void> ready() {
        return ready.minimalCompletionStage();
    }

    @Override
    public RankStats stats() {
        var local = projection.stats();
        return new RankStats(local.personalized(), local.coldStarts(), local.storageFallbacks(),
                local.failedWrites() + rejectedWrites.sum(), local.queueDepth(), local.pendingItems(),
                retries(), deadLetters(), local.rankingBytesRead());
    }

    @Override
    public String applicationId() {
        return projection.applicationId();
    }

    @Override
    public boolean isIndexed(String id) {
        return projection.isIndexed(id);
    }

    @Override public boolean isEmpty() { return projection.isEmpty(); }
    @Override public boolean isRemoved(String item) { return projection.isRemoved(item); }
    @Override public boolean isErased(String user) { return projection.isErased(user); }
    @Override public Instant historyStart() { return projection.historyStart(); }
    @Override public Map<String, Double> similarities(String user, List<String> ids) {
        return projection.similarities(user, ids);
    }

    @Override
    public CompletionStage<Void> removeItem(String item) {
        return publish(topics.items(), new Message(1, "remove", item, null, null,
                null, null, null, Instant.now().toString()));
    }

    @Override
    public CompletionStage<Void> eraseUser(String user) {
        return publish(topics.events(), new Message(1, "erase", null, null, null,
                user, null, null, Instant.now().toString()));
    }

    @Override
    public CompletionStage<Void> indexItem(String id, String text) {
        return indexRevision(id, null, text);
    }

    public CompletionStage<Void> indexRevision(String id, String revision, String text) {
        return publish(topics.items(), Message.item(id, revision, text));
    }

    @Override
    public CompletionStage<Void> track(String event, String user, String item, Action action) {
        return track(event, user, item, action, Instant.now());
    }

    @Override
    public CompletionStage<Void> track(String event, String user, String item, Action action, Instant time) {
        return trackRevision(event, user, item, null, action, time);
    }

    public CompletionStage<Void> trackRevision(String event, String user, String item, String revision,
            Action action, Instant time) {
        return publish(topics.events(), Message.interaction(event, user, item, revision, action, time));
    }

    private CompletionStage<Void> publish(String topic, Message message) {
        if (closed) {
            throw new IllegalStateException("KafkaRankKit is closed");
        }
        if (!ready.isDone()) {
            rejectedWrites.increment();
            return CompletableFuture.failedStage(new IllegalStateException("Kafka topics are not ready"));
        }
        if (ready.isCompletedExceptionally()) {
            rejectedWrites.increment();
            return ready();
        }
        byte[] bytes = message.encode();
        var accepted = new CompletableFuture<Void>();
        try {
            producer.send(new ProducerRecord<>(topic, applicationId() + ":" + message.key(), bytes),
                    (metadata, error) -> {
                        if (error == null) {
                            accepted.complete(null);
                        } else {
                            accepted.completeExceptionally(error);
                        }
                    });
        } catch (KafkaException failure) {
            accepted.completeExceptionally(failure);
        }
        return accepted.whenComplete((ignored, failure) -> {
            if (failure != null) {
                rejectedWrites.increment();
            }
        }).minimalCompletionStage();
    }

    @Override
    public <T> RankResult<T> rankDetailed(String user, List<T> items, Function<? super T, String> id) {
        return projection.rankDetailed(user, items, id);
    }

    private void consume(String topic) {
        Map<String, Object> props = new HashMap<>(settings.properties());
        props.put("group.id", topics.group(generation, topic));
        props.put("enable.auto.commit", false);
        props.put("auto.offset.reset", "earliest");
        props.put("allow.auto.create.topics", false);
        props.put("max.poll.records", 1);
        while (!closed) {
            try (var consumer = new KafkaConsumer<>(props, new StringDeserializer(), new ByteArrayDeserializer())) {
                consumer.subscribe(List.of(topic));
                while (!closed) {
                    for (var record : consumer.poll(Duration.ofMillis(200))) {
                        process(record);
                        consumer.commitSync(Duration.ofSeconds(5));
                    }
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException | RuntimeException failure) {
                // Rejoin from the last committed offset, never skip an unconfirmed Redis write.
                if (!closed) {
                    retry(failure);
                }
            }
        }
    }

    private void retry(Throwable failure) {
        retries.increment();
        LOG.log(System.Logger.Level.WARNING, "Retrying Kafka worker: {0}", failure.getClass().getSimpleName());
        try {
            Thread.sleep(500);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void process(ConsumerRecord<String, byte[]> record) throws InterruptedException, ExecutionException {
        Message message;
        try {
            message = Message.decode(record.value());
            if (!(applicationId() + ":" + message.key()).equals(record.key())
                    || message.catalog() != record.topic().equals(topics.items())) {
                throw new IllegalArgumentException("Wrong topic or partition key");
            }
        } catch (IOException | IllegalArgumentException | DateTimeParseException | NullPointerException invalid) {
            reject(record, "invalid-record");
            return;
        }
        if (message.type().equals("erase")) {
            projection.eraseUser(message.user()).toCompletableFuture().get();
            return;
        }
        if (message.type().equals("remove")) {
            projection.removeItem(message.item()).toCompletableFuture().get();
            return;
        }
        if (projection.isRemoved(message.item())) {
            return;
        }
        if (message.type().equals("item")) {
            if (message.revision() != null && !projection.isIndexed(message.reference())) {
                projection.indexItem(message.reference(), message.text()).toCompletableFuture().get();
            }
            projection.indexItem(message.item(), message.text()).toCompletableFuture().get();
            return;
        }
        if (projection.isErased(message.user()) || Instant.parse(message.time()).isBefore(historyStart())) {
            return;
        }
        long start = System.nanoTime();
        while (!projection.isIndexed(message.reference())) {
            if (closed) {
                throw new IllegalStateException("Closing before the interaction could be applied");
            }
            if (projection.isRemoved(message.item())) {
                return;
            }
            if (System.nanoTime() - start >= settings.itemWait().toNanos()) {
                reject(record, "missing-item");
                return;
            }
            retries.increment();
            Thread.sleep(50);
        }
        try {
            projection.track(message.event(), message.user(), message.reference(), Action.of(message.action()),
                    Instant.parse(message.time())).toCompletableFuture().get();
        } catch (IllegalArgumentException invalid) {
            reject(record, "invalid-interaction");
        }
    }

    private void reject(ConsumerRecord<String, byte[]> record, String reason)
            throws InterruptedException, ExecutionException {
        var dead = new ProducerRecord<>(topics.dead(), record.key(), record.value());
        String source = record.topic() + ":" + record.partition() + ":" + record.offset();
        dead.headers().add("source", source.getBytes(StandardCharsets.UTF_8));
        dead.headers().add("reason", reason.getBytes(StandardCharsets.UTF_8));
        producer.send(dead).get();
        deadLetters.increment();
    }

    public long deadLetters() { return deadLetters.sum(); }
    public long retries() { return retries.sum(); }

    /** Broker end offsets minus committed offsets; never called by rank. */
    public long lag() throws ExecutionException, InterruptedException {
        return topics.lag(admin, generation, settings.partitions(), List.of(topics.items(), topics.events()));
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        ready.completeExceptionally(new IllegalStateException("RankKit closed before Kafka was ready"));
        // Let poll return normally so the Kafka client can leave its group without interruption.
        workers.shutdown();
        try {
            if (!workers.awaitTermination(12, TimeUnit.SECONDS)) {
                workers.shutdownNow();
            }
            if (!workers.awaitTermination(3, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Kafka workers did not terminate");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted closing Kafka", interrupted);
        } finally {
            producer.close(Duration.ofSeconds(5));
            admin.close(Duration.ofSeconds(5));
            projection.close();
        }
    }
}
