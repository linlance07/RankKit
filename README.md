# RankKit

Personalized ordering for the lists your Java application already has.

Your application tells RankKit about its items and what users do with them. When it shows a list, such as search results or a category page, RankKit returns the same items reordered for that user. Your application still decides which items are eligible to show, so search, filtering, stock and permissions stay with it.

> [!NOTE]
> **Preview.** MiniLM runs on the CPU inside your application. In-memory storage is the default; Redis and Kafka are optional.

New to the project? The [beginner's guide](docs/how-it-works.md) covers laptop setup, how data flows through every class, and how each mode works.

## Requirements

- Java 17 or newer (developed with Azul Zulu 17)

## Build

```sh
./mvnw verify
```

The Maven Wrapper downloads and verifies the pinned Maven version the first time it runs.
For core tests without native dependencies or a model download, use `./mvnw -pl rankkit-core verify`.

Maven runs [Lombok](https://projectlombok.org/) during compilation. Applications using RankKit don't need Lombok. When editing RankKit, enable annotation processing in your IDE. To include generated builder methods in Javadoc, run [delombok](https://projectlombok.org/features/delombok) on the module's source directory first.

## Run the local preview

From the repository root with Java 17:

```sh
./mvnw install
./mvnw -f examples/pom.xml compile exec:java
```

On Windows use `.\mvnw.cmd` instead of `./mvnw`. The [example](examples/src/main/java/com/example/LocalPreview.java) is a separate Maven consumer, not a published module. Its [POM](examples/pom.xml) depends only on the installed RankKit snapshot. After the first run, add `-o` to run Maven offline.

- The shop imports dated saves and views before a fixed ranking time. The gamer gets the mouse first, the runner gets shoes first, and a new user keeps the original order. The unindexed arrival stays in the middle.
- The article feed uses the same API with article slugs. Saving a Mars story moves the rover article above the baking article.
- The shop holds back a later purchase and save. It scores the same three candidates before and after personalization. With one relevant item, NDCG@10 awards 1 for first place, 0.5 for third, and 0 outside the top ten. The two synthetic cases average **0.750 original vs 1.000 personalized**. This checks the example, not real-world recommendation quality.

The consumer resolved 173.4 MiB of runtime JARs. On an Apple M1 Pro with Zulu 17 and `-Xmx512m`, the two demos peaked at about 694 MiB resident memory, including native allocations outside the heap. This is not a minimum or a process limit. Each item vector alone takes 1,536 bytes before map and object overhead. The in-memory catalog and user count have no global cap. Restarting loses both: reindex items and replay recent events with their original timestamps.

## Local embeddings

Run `./mvnw install` from this checkout, then add `io.github.linlance07:rankkit-onnx:0.1.0-SNAPSHOT` to your Maven project. It includes `rankkit-core` and a service-loaded embedder. No model server, Python, API key or separate model download is required.

```java
import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import java.util.List;
import java.util.concurrent.TimeUnit;

class Shop {
    public static void main(String[] args) throws Exception {
        try (RankKit kit = RankKit.builder().applicationId("shop").build()) {
            kit.indexItem("P101", "Mechanical Gaming Keyboard").toCompletableFuture().get(30, TimeUnit.SECONDS);
            kit.indexItem("P102", "Wireless Gaming Mouse").toCompletableFuture().get(30, TimeUnit.SECONDS);
            kit.indexItem("P103", "Running Shoes").toCompletableFuture().get(30, TimeUnit.SECONDS);
            kit.track("event-1", "user-42", "P101", Action.SAVE).toCompletableFuture().get(30, TimeUnit.SECONDS);
            System.out.println(kit.rank("user-42", List.of("P103", "P102"), id -> id)); // [P102, P103]
        }
    }
}
```

In a service, share one instance per application and close it on shutdown. The demo waits for readiness; normal ranking never waits for model inference. Use `kit.rank(userId, products, Product::getId)` with your own objects. `rank` returns a new list without modifying the input. `rankDetailed` also reports the reason and scored count.

- Writes run in order on one worker. Observe every completion stage for failures. A full write queue (1,024 waiting) or pending event buffer (1,024 unique events) fails the stage with `RejectedExecutionException`. Retry with the same event ID and original timestamp. Do not block worker callbacks on other writes or close the instance from them.
- Index completion means the vector is ready. Tracking completes when applied **or** accepted for an unknown item. The latter waits up to one minute by default. Configure `missingItemTimeout(Duration)` and `onMissingItem((userId, eventId) -> ...)` to handle expiration or shutdown; otherwise RankKit logs a warning without IDs. Closing drains writes before releasing the default model.
- An explicit `.embedder(...)` wins over discovery and remains caller-owned. For trusted compatible exports, use `new MiniLmEmbedder(directory)` from `io.github.linlance07.rankkit.onnx` with `model.onnx` and `tokenizer.json`. Close the embedder after closing RankKit. For another model family supply your own `Embedder` to `rankkit-core`.

### Model and native dependencies

The [Apache-2.0 MiniLM export](https://huggingface.co/Xenova/all-MiniLM-L6-v2) and tokenizer come from [LangChain4j](https://docs.langchain4j.dev/integrations/embedding-models/in-process) `1.25.0-beta35`. RankKit uses its assets, not its inference wrapper, so it can release native sessions and enforce 256 WordPieces including special tokens. DJL Tokenizers `0.40.0` and ONNX Runtime `1.23.2` run locally. The result is a normalized 384-value vector. See the [model card](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) for language and input limitations.

Native targets for CI are Linux x64/ARM64, Apple Silicon macOS and Windows x64. Use `DJL_OFFLINE=true ./mvnw -o verify` after dependencies are cached. The model test compares all 384 coordinates against an independently padded Python reference with absolute tolerance `1e-5`.

## Share state with Redis

Add `io.github.linlance07:rankkit-redis:0.1.0-SNAPSHOT` alongside `rankkit-onnx` after running `./mvnw install`. The application supplies Redis. In the example above, replace the builder with:

```java
var storage = new io.github.linlance07.rankkit.redis.RedisStorage(
        io.lettuce.core.RedisURI.create(System.getenv("REDIS_URL")),
        "minilm-l6-v2-1.25.0", java.time.Duration.ofMillis(250));
try (RankKit kit = RankKit.builder().applicationId("shop").storage(storage).build()) {
    // The same indexItem, track and rank calls work across instances.
}
```

Use a secret store for credentials and `rediss://` for TLS. For Sentinel, pass a Lettuce `RedisURI.Builder.sentinel(host, port, masterName).build()` with the appropriate authentication and TLS options. For Cluster use `new RedisStorage(seeds, true, "rankkit", modelVersion, timeout)` with a list of seed URIs. For a custom standalone namespace use the same constructor with `List.of(server)` and `false`.

- **Isolation:** Keys start with `rankkit:shop:` by default. Namespace and application ID accept letters, digits, `.`, `_` and `-`. A generation fingerprint covers schema, model version, dimensions, weights, half-life and history limits. Use the same settings on all instances. Change the model version when changing the model or tokenizer. A new generation starts empty: reindex and replay history. Items persist until removed by the operator; user state expires after the newest event leaves the history window.
- **Permissions:** Restrict the Redis user to `~rankkit:shop:*` and `+get +mget +set +del +exists +eval +ping +hello` for standalone DB 0. Maintenance (rebuild and item removal) also needs `SCAN`, which can reveal unrelated key names; use a dedicated Redis for this. Permit `CLIENT SETINFO` where supported, `SELECT` for other databases and `CLIENT SETNAME` if configured. Cluster discovery also needs topology commands (`CLUSTER NODES`, `SLOTS`, `SHARDS`, `INFO`, `ASKING` as applicable); Sentinel credentials need master discovery and failover notifications. Use separate ACLs for different trust boundaries.
- **Consistency:** One binary user value contains the profile, recent history and deduplication entries. A single-key Lua compare-and-set retries concurrent updates up to 16 times. Each write stage reports errors. Preserve event IDs and timestamps when retrying. Pending events for unindexed items remain local; a worker checks Redis for items indexed elsewhere. Redis is not an event log: configure persistence and avoid evicting active keys.
- **Reads:** `rankDetailed` reports `STORAGE_UNAVAILABLE` with the original order and zero scored items on a timeout or connection failure. This differs from `COLD_START`. Invalid data and command permission errors are not cold starts. A bounded worker batches the profile and candidates with `MGET` (split by slot for Cluster), refreshing expired history only when necessary. The timeout covers storage, not application callbacks or sorting. The maximum is 1,000 candidates per Redis call. On an M1 Pro, 30 warm loopback reads of 1,000 384-dimensional vectors measured about 19 ms median and 27 ms p95. Measure with your own network and concurrency before choosing a deadline.

Run the Redis contract with Docker: `./mvnw -pl rankkit-redis -am test -Drankkit.redis.it=true`. To use a dedicated test server instead, append `-Drankkit.redis.uri=redis://127.0.0.1:6379`. Tests write randomized application namespaces; do not point them at production.

## Durable ingestion with Kafka

Add `io.github.linlance07:rankkit-kafka:0.1.0-SNAPSHOT` alongside Redis. Wrap a Redis-backed instance with `new KafkaRankKit(projection, new KafkaSettings(Map.of("bootstrap.servers", brokers)), "v1")` from `io.github.linlance07.rankkit.kafka`. The wrapper owns the projection. Wait for `ready()` before publishing. Kafka write stages now confirm **broker acceptance**, not visibility. Reads use Redis without contacting Kafka. Share a Redis generation between consumers in the same group.

By default the adapter creates `rankkit.<app>.items`, `.interactions` and `.dead-letter` with three partitions, one replica and `cleanup.policy=delete,retention.ms=-1,retention.bytes=-1`. This intentionally retains history indefinitely for local replay: monitor disk usage. `KafkaSettings` accepts a prefix, partition and replica counts, topic creation switch, missing-item wait and client properties including TLS/SASL. For pre-created topics grant read/describe/config access, write access and group access to `rankkit.<app>.<generation>.catalog` and `.events`. Do not change partition counts in place.

Each topic uses versioned JSON, keyed by application plus item or user. For changing content use `indexRevision(id, revision, text)` and `trackRevision(eventId, user, id, revision, action, time)` with immutable revision IDs. Without revisions use stable item IDs. Keep event IDs and timestamps unchanged for retries. Workers commit offsets **after** Redis acknowledges a write. Recovery is at-least-once, not an atomic transaction across Redis and Kafka. Invalid records and unresolved item references are copied to the dead-letter topic with `source` and `reason` headers before advancing. Inspect and correct them before republishing; never treat the dead-letter log as public data.

Verify on dedicated local test services: `./mvnw -pl rankkit-kafka -am test -Drankkit.kafka.bootstrap=127.0.0.1:9092 -Drankkit.redis.uri=redis://127.0.0.1:6379`. The tests create isolated application topics.

## Recovery and deletion

For a learning exercise on a dedicated broker, call `Recovery.Sample.capture(active, userId, candidateIds)` on representative lists after `active.lag()` reaches zero. Store the checks securely before simulating data loss. A sample contains user and item IDs. Use the same clock and configuration for an exact replay, or provide independently validated expected samples for a changed model.

```java
// active is a KafkaRankKit. green is a new, empty Redis-backed RankKit for the same app.
try (Recovery router = new Recovery(active)) {
    router.rebuild(green, "green", checks, Duration.ofMinutes(5));
    // Resolve router.current() for each request. Both generations keep consuming.
    router.rollback(); // or router.finish() to retire the previous generation
}
```

Use a fresh Redis namespace and unused consumer generation, never an empty Redis with old committed offsets. The controller checks for truncated logs, restores the catalog before interactions, waits for committed offsets, and checks ordering, counts and cosine scores (tolerance `1e-5`). Mismatches and rejected records block cutover. Pause publishers during final validation, and retry with a new namespace if checks fail. This switch is local to the process, not a fleet-wide deployment. Keep the old storage until rollback is no longer needed. If Kafka itself was lost, restore backups before attempting recovery. Keep the full catalog and at least the history window (90 days by default) plus rebuild time; this preview requires full logs starting at offset zero.

`eraseUser(id)` removes the profile and history; `removeItem(id)` removes the item and revisions and recomputes affected profiles. Both retire the ID. With Kafka they publish ordered deletion records, so wait for consumption before verifying. Do not reuse retired IDs. Redis keeps marker keys and Kafka retains previous payloads, including dead letters: this is **logical erasure, not physical destruction of personal data**. Use opaque identifiers, restrict access to storage and backups, and define retention and physical deletion procedures before handling any real user data.

## Spring Boot 3.5 / Java 17

After `./mvnw install`, add only `io.github.linlance07:rankkit-spring-boot-starter:0.1.0-SNAPSHOT`. Inject `RankKit` into your service. Spring closes it at shutdown. The [shop](examples/spring-boot/src/main/java/com/example/Shop.java) uses real product objects; its extra Spring Kafka dependency is for the optional application listener, not required by RankKit.

```yaml
rankkit:
  application-id: shop
  mode: local
  weights:
    save: 3
  half-life: 14d
  history-window: 90d
  history-limit: 100
  timeout: 250ms
  missing-item-timeout: 1m
```

```sh
./mvnw -f examples/spring-boot/pom.xml package
java -jar examples/spring-boot/target/spring-shop-1.0-SNAPSHOT.jar
```

Local mode creates no RankKit broker or Redis connections. In distributed mode supply `spring.kafka.bootstrap-servers` and `spring.data.redis.url` or Redis host/port. RankKit reuses transport, authentication and TLS settings, not your application consumer group or serializers. Dedicated `rankkit.kafka.bootstrap-servers` and `rankkit.redis.*` use their own settings instead. The Actuator `rankKit` health contributor reports connection failures and lag. A custom `RankKit`, `Embedder`, `ScoringStrategy`, `RankStore.Factory` or `KafkaSettings` bean overrides the corresponding default. Use `rankkit.model-dir` for a trusted local export and change `rankkit.model-version` and `rankkit.generation` when rebuilding. Distributed topic options include `namespace`, `partitions`, `replicas` and `create-topics`.

Optional **local only**: with a running Podman machine and Compose provider, `podman compose -f examples/spring-boot/compose.yaml up -d` starts the loopback services. You can also run local binaries. Once both are ready:

```sh
java -jar examples/spring-boot/target/spring-shop-1.0-SNAPSHOT.jar \
  --rankkit.mode=distributed --spring.kafka.bootstrap-servers=127.0.0.1:9092 \
  --spring.data.redis.url=redis://127.0.0.1:6379
```

To forward an existing dedicated test topic, add `--shop.orders-topic=orders`. Each record is a UTF-8 string `eventId,userId,sku,ISO-8601-time` without quoting. The listener uses a separate group and waits for acceptance. Stop it with Ctrl+C. Stop only the demo services with `podman compose -f examples/spring-boot/compose.yaml down`. These ephemeral examples are not a deployment setup.

## Measure it locally (M8)

The [benchmarks](benchmarks/) are a separate Maven consumer. They are not runtime dependencies. Run these commands from the checkout root on macOS/Linux with JDK 17. The first build resolves the model artifacts; subsequent runs can use `-o`. Use only disposable local services for the distributed tests: each run creates a new application namespace and Kafka topics.

```sh
./mvnw install
./mvnw -f benchmarks/pom.xml clean package
CP="benchmarks/target/classes:$(cat benchmarks/target/classpath.txt)"
java -cp "$CP" com.example.Quality
java -cp "$CP" org.openjdk.jmh.Main ScoringBenchmark -prof gc -foe true
java -Xms128m -Xmx512m -cp "$CP" com.example.Load memory
# Optional, after starting the local Redis and Kafka processes
java -Xms128m -Xmx512m -cp "$CP" com.example.Load redis
java -Xms128m -Xmx512m -cp "$CP" com.example.Load kafka
```

Redis defaults to `127.0.0.1:6379` and Kafka to `127.0.0.1:9092`. Override with `-Drankkit.redis.uri=redis://127.0.0.1:50001` and `-Drankkit.kafka.bootstrap=127.0.0.1:50010` before the Java class name. For process memory on macOS, prefix `java` with `/usr/bin/time -l` and add `-XX:NativeMemoryTracking=summary -XX:+UnlockDiagnosticVMOptions -XX:+PrintNMTStatistics` before `-cp`.

### Quality check, not a business result

[Quality](benchmarks/src/main/java/com/example/Quality.java) accepts an optional file like [synthetic.psv](benchmarks/synthetic.psv). The first line is the UTC cutoff. Use `item|id|description`, one `show|user|ordered,eligible,ids` per user and `event|id|user|item|action|UTC-time`. Index only catalog text available at the cutoff. Use permitted, de-identified data and stable IDs. Only earlier events within the history window build a profile. Later saves and purchases are binary relevance labels; impressions without a relevant eligible item are excluded and counted in the coverage denominator.

On the fixture, both full MiniLM (79.2 MiB model JAR) and INT8 (15.7 MiB) evaluated 10/10 impressions and scored 48/60 slots. Warm users (8) averaged NDCG@10 **0.5974 original vs 0.9195 personalized**. The paired 95% bootstrap interval for the difference was **−0.0155 to 0.5549** (2,000 resamples, seed 42). It includes zero. The two cold users retained the original order and averaged 0.7500 in both cases. The INT8 comparison is confined to this harness. There is no representative customer data here and no demonstrated real-world uplift.

### Reference run

Apple M1 Pro, 10 cores, 16 GiB, Zulu 17.0.7, full MiniLM CPU, Redis 7.2.17 and Kafka 4.1.2 on loopback. These are learning targets, not production guarantees. [Load](benchmarks/src/main/java/com/example/Load.java) uses one client, 1,000 items with alternating gaming and running descriptions, 30 warmup and 200 timed rankings per size. It fails on lost candidates, unexpected fallbacks, changed scores after duplicate delivery, or missed budgets: ranking p95 ≤10 ms in memory and ≤100 ms with Redis; event visibility p95 ≤250 ms without Kafka and ≤2 s with Kafka.

| Mode | Items | Calls/s | p50 / p95 / p99 (ms) | Caller allocation (B/call) | Redis payload (B/call) |
| --- | ---: | ---: | --- | ---: | ---: |
| Memory | 10 | 40,510 | 0.019 / 0.025 / 0.097 | 1,253 | 0 |
| Memory | 100 | 14,743 | 0.056 / 0.078 / 0.104 | 10,072 | 0 |
| Memory | 1,000 | 1,552 | 0.554 / 0.756 / 0.869 | 96,693 | 0 |
| Redis | 10 | 2,466 | 0.385 / 0.476 / 0.566 | 1,269 | 17,149 |
| Redis | 100 | 494 | 2.005 / 2.123 / 2.201 | 10,088 | 156,829 |
| Redis | 1,000 | 58 | 16.942 / 17.895 / 19.758 | 66,567 | 1,553,629 |
| Kafka + Redis | 10 | 2,496 | 0.384 / 0.503 / 0.828 | 1,269 | 17,149 |
| Kafka + Redis | 100 | 509 | 1.909 / 2.082 / 2.175 | 10,088 | 156,829 |
| Kafka + Redis | 1,000 | 58 | 16.958 / 17.972 / 19.852 | 66,598 | 1,553,629 |

| Mode | Items indexed/s | Event-to-visible p95 (ms) | Peak RSS (MiB) | JVM non-heap committed at exit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Memory | 323.5 | 0.224 | 592 | 134 |
| Redis | 265.2 | 2.394 | 554 | 173 |
| Kafka + Redis | 86.2 | 12.176 | 546 | 193 |

Visibility includes acknowledgement and polling for a personalized result for 20 new users. Calls/s includes candidate checks. Caller allocation excludes worker threads; Redis bytes exclude transport framing. JVM native tracking excludes third-party native allocations, so also inspect peak RSS. The main cost at 1,000 items is moving and decoding about 1.5 MiB per request. [JMH](benchmarks/src/main/java/io/github/linlance07/rankkit/ScoringBenchmark.java) isolated scoring alone at 3.154, 31.746 and 316.181 microseconds per batch, respectively (one fork, two warmups, four measurements, under 1 byte allocated per batch).

`kit.stats()` reports local counters and queue depths. Spring exposes `rankkit.rank` by outcome, `rankkit.queue.depth`, `rankkit.pending`, `rankkit.writes.failed`, `rankkit.kafka.retries`, `rankkit.kafka.dead.letters` and `rankkit.storage.bytes`. Consumer lag is available separately through `KafkaRankKit.lag()` and Actuator health so metrics collection does not contact Kafka. No user IDs or descriptions are metric labels.

Run all local integration tests against dedicated servers with `./mvnw verify -Drankkit.redis.it=true -Drankkit.redis.uri=redis://127.0.0.1:6379 -Drankkit.kafka.bootstrap=127.0.0.1:9092`. Without these settings, live-service tests are skipped; the blocked worker, queue overload, stalled Redis connection, unavailable broker and shutdown tests still run.

## How ranking works

- Each item's text becomes a vector, so items with similar meanings point in similar directions.
- A user's profile adds up the vectors of the items they interacted with. A view counts 1, a save 3 and a purchase 5. Change these or add your own actions with `weight(...)`.
- Older interactions count less: each loses half its influence every 14 days (`halfLife`). Only each user's 100 most recent interactions (`historyLimit`) from the last 90 days (`historyWindow`) count.
- Items are ordered by how closely they match the profile. Items that aren't indexed keep their positions, and items with equal scores keep your order. To change the scoring, supply a `ScoringStrategy`.
- Users with no recent activity get your original order, reported as `COLD_START`.
- Tracking an event ID again has no effect, so retries are safe. RankKit remembers each user's 200 most recent event IDs from the history window. Interactions count by when they happened, not when they arrive.

## License

[MIT](LICENSE)
