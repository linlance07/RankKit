# How RankKit works: a beginner's guide

This guide explains the whole repository: how to set up your laptop, how an application sends data, and what happens to that data inside every class until a personalized list comes back. It assumes you know basic Java, but not Maven, Redis, Kafka, Spring Boot or AI.

> **About the code links:** links such as [`DefaultRankKit.java:144`][drk-index] open the file at that line. They match commit `6a819ea` and may drift by a few lines as the code changes.

## Contents

1. [RankKit in one minute](#1-rankkit-in-one-minute)
2. [Words you'll meet](#2-words-youll-meet)
3. [The repository at a glance](#3-the-repository-at-a-glance)
4. [Set up your laptop](#4-set-up-your-laptop)
5. [How your application sends data](#5-how-your-application-sends-data)
6. [Inside RankKit: local mode, step by step](#6-inside-rankkit-local-mode-step-by-step)
7. [Shared mode: Redis](#7-shared-mode-redis)
8. [Durable mode: Kafka and Redis](#8-durable-mode-kafka-and-redis)
9. [Deleting, rebuilding and rolling back](#9-deleting-rebuilding-and-rolling-back)
10. [The Spring Boot starter](#10-the-spring-boot-starter)
11. [Watching it work: stats, metrics and benchmarks](#11-watching-it-work-stats-metrics-and-benchmarks)
12. [Build, tests and CI](#12-build-tests-and-ci)
13. [One click, traced through every layer](#13-one-click-traced-through-every-layer)
14. [Class reference](#14-class-reference)
15. [Limits, and what to explore next](#15-limits-and-what-to-explore-next)

## 1. RankKit in one minute

Picture an online shop. It can already search its products and hide the ones that are out of stock. What it can't do is put the products *this particular person* is most likely to want at the top. RankKit adds that, and only that:

1. You describe each **item** to RankKit: an ID and some text.
2. You tell RankKit what each **user does**: user 42 saved item P101.
3. Before you show a list, you give RankKit the list. It hands back **the same items, reordered for that user**.

```
indexItem("P101", "Mechanical Gaming Keyboard")      <- describe items
indexItem("P102", "Wireless Gaming Mouse")
indexItem("P103", "Running Shoes")
track("event-1", "user-42", "P101", SAVE)            <- user 42 saved the keyboard
rank("user-42", [shoes, mouse])  ->  [mouse, shoes]  <- the mouse is more like what they saved
```

How does RankKit know a mouse is closer to a keyboard than shoes are? A small, pre-trained AI model called **MiniLM** turns each description into 384 numbers that capture its meaning. Descriptions of similar things get similar numbers. RankKit combines the numbers of the items a user interacted with into a **profile**, and sorts the list by how close each item is to that profile.

RankKit never adds or removes items. Your app still decides what's allowed on the list; RankKit only changes the order.

You can run it in three ways:

| Mode | Where the data lives | Good for | Modules you need |
|---|---|---|---|
| **Local** | The memory of one Java process | Learning, demos, a single app instance | `rankkit-core` and `rankkit-onnx` |
| **Shared** | Redis | Several app instances that must see the same profiles | adds `rankkit-redis` |
| **Durable** | Kafka (a log of every event), copied into Redis | Writes that survive crashes and can be replayed | adds `rankkit-kafka` |

Spring Boot apps can get any of these set up automatically by `rankkit-spring-boot-starter`.

## 2. Words you'll meet

### Java and building

| Term | What it means here |
|---|---|
| **JDK** | The Java Development Kit: the compiler (`javac`) and the runtime (`java`). RankKit needs version 17 or newer. |
| **Library** | Code that other programs call. RankKit has no `main` method of its own; it runs when your code calls it. |
| **Maven** | The build tool. It reads `pom.xml` files, downloads dependencies, compiles, runs tests and packages JARs. |
| **Maven Wrapper** | The `mvnw` and `mvnw.cmd` scripts. They download the exact Maven version this project expects, so you don't install Maven yourself. |
| **POM** | A `pom.xml` file: one project's build description. |
| **Module** | A sub-project with its own POM that produces one JAR. RankKit has five. |
| **JAR** | A zip file of compiled classes plus resources, such as the AI model. |
| **Local repository** | `~/.m2/repository`, where Maven keeps downloaded JARs. `./mvnw install` also puts RankKit's own JARs there. |
| **Interface** | A contract that lists methods without implementing them, such as `RankKit` or `RankStore`. Classes *implement* it. |
| **Record** | A short Java class for holding data, for example `record Action(String key)`. |
| **Builder** | An object you configure one setting at a time, then call `build()`. |
| **Lombok** | A compile-time tool that writes repetitive code, such as setters and constructors, from annotations like `@Setter`. |
| **CompletionStage** | A receipt for work that finishes later. You can wait for it or attach a callback. |
| **Thread** | An independent line of execution. RankKit does writes on a background thread so ranking never waits for them. |
| **ServiceLoader** | Java's built-in plug-in mechanism. A JAR lists implementations in `META-INF/services/<interface name>`, and Java can find them. |

### AI and ranking

| Term | What it means here |
|---|---|
| **Tokenizer, token** | The tokenizer splits text into pieces the model knows, such as `gaming` and `keyboard`, and turns each piece into a number. |
| **Embedding, vector** | A list of numbers that represents meaning. MiniLM produces 384 numbers per text. |
| **ONNX, ONNX Runtime** | ONNX is a file format for trained models. ONNX Runtime is the engine that runs such a file inside Java. |
| **Inference** | Running an already-trained model on new input. RankKit never trains a model. |
| **Unit vector** | A vector scaled to length 1, so only its direction is left. |
| **Cosine similarity** | How closely two vectors point the same way: 1 means the same direction, 0 unrelated, −1 opposite. |
| **Profile** | A user's interest vector: a weighted sum of the vectors of the items they interacted with. |
| **Action weight** | How strongly an action signals interest. Defaults: view 1, save 3, purchase 5. |
| **Half-life** | How long an interaction takes to lose half its influence. Default: 14 days. |
| **History window** | How far back interactions count. Default: 90 days. |
| **Cold start** | A user with no usable profile, such as a new user. They get your original order. |
| **Candidate** | One item in the list you ask RankKit to rank. |
| **NDCG@10** | A score from 0 to 1 for a ranked list. It's higher when the items a user later liked appear near the top. |

### Infrastructure

| Term | What it means here |
|---|---|
| **Redis** | A fast database that keeps keys and values in memory and is shared by every app instance. |
| **TTL** | "Time to live." Redis deletes a key automatically when its TTL runs out. |
| **Lua script** | A small program that Redis runs without letting any other command in between. |
| **Compare-and-set** | "Write this only if the value is still what I read." It stops two writers overwriting each other. |
| **Kafka** | A durable, ordered log of messages. Producers append messages; consumers read them. |
| **Topic, partition** | A topic is a named log, split into partitions. Messages with the same key always go to the same partition, in order. |
| **Offset** | A message's position within a partition. |
| **Consumer group, commit** | Consumers that share the work of reading a topic. Committing an offset records how far they've processed. |
| **At-least-once** | After a crash, a message may be processed twice, but it's never skipped. RankKit makes repeats harmless. |
| **Dead-letter topic** | Where messages that can't be processed are parked for a person to inspect. |
| **Spring Boot auto-configuration** | Code that creates objects, called beans, automatically when a library is on the classpath. |
| **Actuator, Micrometer** | Spring Boot's health endpoints and its metrics library. |

## 3. The repository at a glance

```
RankKit/
├── pom.xml                        parent build: Java 17, strict warnings, list of modules
├── mvnw, mvnw.cmd, .mvn/          Maven Wrapper (pins Maven 3.10.3 and its checksum)
├── rankkit-core/                  the engine: API, profiles, ranking, in-memory storage
├── rankkit-onnx/                  the AI model: MiniLM run by ONNX Runtime
├── rankkit-redis/                 shared storage in Redis
├── rankkit-kafka/                 durable ingestion through Kafka, plus rebuild and rollback
├── rankkit-spring-boot-starter/   automatic setup for Spring Boot apps
├── examples/                      plain Java demo (a separate Maven project)
│   └── spring-boot/               Spring Boot shop demo (another separate project)
├── benchmarks/                    quality and performance measurements (separate project)
├── docs/                          this guide
├── .github/workflows/ci.yml       GitHub Actions: build and test on six JDK and OS combinations
└── README.md                      quick reference
```

Every module uses Maven's standard layout: `src/main/java` holds the code that ships, `src/main/resources` holds non-code files that ship, and `src/test/java` holds tests that never ship.

How the modules depend on each other:

```
                          rankkit-core
                  (API, engine, memory storage)
                 ^             ^             ^
                 |             |             |
          rankkit-onnx   rankkit-redis   rankkit-kafka
          (AI model)     (shared state)  (durable log)
                 ^             ^             ^
                 +-------------+-------------+
                               |
                 rankkit-spring-boot-starter
```

`rankkit-core` needs nothing but the JDK at runtime. Each other module adds one capability.

The three things your app does, and which parts handle them:

```
                        your application
         indexItem             track                rank
             |                   |                    |
             v                   v                    v
   +----------------------------------------------------------+
   |  RankKit interface:  DefaultRankKit  (or KafkaRankKit)   |
   +----------------------------------------------------------+
             |                   |                    |
      Embedder: text      UserState, Profile:   Profile.similarity,
      to vector           update the user's     ScoringStrategy,
      (MiniLmEmbedder)    interests             sort
             |                   |                    |
             v                   v                    v
   +----------------------------------------------------------+
   |  RankStore:  MemoryStore  or  RedisStore                 |
   +----------------------------------------------------------+
```

### The key design idea: interfaces with swappable parts

`rankkit-core` defines a few interfaces. Other modules plug in implementations, so the ranking logic doesn't change when the storage or the model does. This style is often called *ports and adapters*.

| Interface (in `rankkit-core`) | Its job | Implementations |
|---|---|---|
| [`RankKit`][rk] | The API your app calls | [`DefaultRankKit`][drk] does the work. [`KafkaRankKit`][krk] puts Kafka in front of a `DefaultRankKit`. |
| [`Embedder`][embedder] | Turn text into a vector | [`MiniLmEmbedder`][mini] (real AI), `TestEmbedder` (hand-made vectors in tests) |
| [`RankStore`][store] | Save and load vectors and profiles | [`MemoryStore`][mem] (default), [`RedisStore`][redis-store] |
| [`ScoringStrategy`][scoring] | Turn a similarity into a score | `ScoringStrategy.SIMILARITY` (default), or your own |

## 4. Set up your laptop

### 4.1 Install the tools

| Tool | Needed for | Notes |
|---|---|---|
| JDK 17 or newer | Everything | Developed with Azul Zulu 17; CI also tests 21 and 25. Check with `java -version`. |
| Git | Getting the code | |
| Internet access, first build only | Downloading Maven and dependencies | A few hundred megabytes, mostly the model's JAR (about 80 MB), ONNX Runtime (about 70 MB) and the tokenizer library (about 17 MB). Later builds can run offline with `-o`. |
| An IDE (optional) | Reading and running code | IntelliJ IDEA, or VS Code with the Java extensions. **Enable annotation processing** so the IDE understands Lombok. |
| Podman or Docker (optional) | The containerized Redis test and the `compose.yaml` demo | Not needed for local mode. |
| Redis 7.2+ and Kafka 4.x (optional) | Trying shared and durable modes | See [4.5](#45-optional-start-redis-and-kafka). |

You don't need to install Maven, Python, a GPU or any AI service: the model runs on your CPU inside Java.

The model's native libraries ship for Linux (x64 and ARM64), macOS on Apple Silicon and Windows x64. Intel Macs aren't covered, because the tokenizer JAR has no library for them.

### 4.2 Build everything

```sh
git clone https://github.com/linlance07/RankKit.git
cd RankKit
java -version      # must report 17 or higher
./mvnw install     # on Windows: .\mvnw.cmd install
```

What happens:

1. **The wrapper fetches Maven.** `mvnw` reads [`.mvn/wrapper/maven-wrapper.properties`](../.mvn/wrapper/maven-wrapper.properties), downloads Maven 3.10.3 once, verifies its SHA-256 checksum, and unpacks it under `~/.m2/wrapper/dists/`.
2. **Maven reads the parent POM.** [`pom.xml`](../pom.xml) lists the five modules and the rules they share (see [12.1](#121-the-parent-pom)).
3. **The modules build in dependency order:** core, onnx, redis, kafka, then the starter. For each one, Maven compiles the code, compiles and runs its tests, packages a JAR and copies it into `~/.m2/repository/io/github/linlance07/`.
4. **Tests that need servers are skipped.** There are 38 tests; 35 run and 3 are skipped unless you provide Redis and Kafka (see [4.6](#46-run-the-tests)).

You'll see `BUILD SUCCESS` at the end.

Why `install` rather than just `verify`? The examples are separate Maven projects. They find RankKit in `~/.m2`, exactly as an outside application would, so the JARs must be installed there first.

### 4.3 Run the first demo (no servers)

```sh
./mvnw -f examples/pom.xml compile exec:java
```

`-f examples/pom.xml` points Maven at the example project, and `exec:java` runs the `main` method of [`LocalPreview`][preview-main]. Expected output (warnings that mention SLF4J are harmless):

```
Shop original: [Running Shoes, Unindexed arrival, Wireless Gaming Mouse]
gamer: [Wireless Gaming Mouse, Unindexed arrival, Running Shoes] PERSONALIZED
runner: [Running Shoes, Unindexed arrival, Wireless Gaming Mouse] PERSONALIZED
Synthetic NDCG@10: original 0.750, personalized 1.000
New user: [Running Shoes, Unindexed arrival, Wireless Gaming Mouse] COLD_START
Articles original: [Baking sourdough bread at home, A new rover mission to Mars]
Reader: [A new rover mission to Mars, Baking sourdough bread at home]
```

How to read it:

- The **gamer** saved a keyboard yesterday, so the mouse moves to the top.
- The **runner** saved running trainers, so the shoes stay on top.
- A **new user** has no history, so they get the shop's original order (`COLD_START`).
- "Unindexed arrival" was never described to RankKit, so it keeps its slot in the middle.
- The **article feed** uses the same API with a different kind of object: saving a Mars story moves the rover article up.

[Section 6](#6-inside-rankkit-local-mode-step-by-step) follows this demo through the code.

### 4.4 Run the Spring Boot shop (no servers)

```sh
./mvnw -f examples/spring-boot/pom.xml package
java -jar examples/spring-boot/target/spring-shop-1.0-SNAPSHOT.jar
```

The last line should be:

```
Personalized: [Product[sku=mouse, description=Wireless gaming mouse], Product[sku=shoes, description=Running shoes]]
```

This app never builds RankKit itself; the starter does it from `application.yml`. See [section 10](#10-the-spring-boot-starter).

### 4.5 Optional: start Redis and Kafka

You need these only for shared and durable modes. Pick one option.

**Option A: containers.** With a running Podman machine, or Docker:

```sh
podman compose -f examples/spring-boot/compose.yaml up -d     # or: docker compose -f ...
```

This starts Redis on `127.0.0.1:6379` and a single-node Kafka on `127.0.0.1:9092`, reachable only from your laptop. Two notes:

- This file hasn't been run end to end yet. The distributed demo *was* verified with the same Redis and Kafka versions started as plain programs (option B).
- `podman compose` needs a Compose provider (`podman-compose` or `docker-compose`). If `podman machine list` shows "Currently starting" for a long time, run `podman machine stop`, then `podman machine start`.

**Option B: plain programs.**

- **Redis:** on macOS, run `brew install redis`, then `redis-server`. It listens on port 6379. Redis 7.2 or newer should work; the tests used 7.2.17.
- **Kafka:** download Kafka 4.1 from [kafka.apache.org](https://kafka.apache.org/downloads), unpack it, and from its folder run:

  ```sh
  KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
  bin/kafka-storage.sh format --standalone -t "$KAFKA_CLUSTER_ID" -c config/server.properties
  bin/kafka-server-start.sh config/server.properties
  ```

  It listens on `localhost:9092`.

Then run the shop in distributed mode:

```sh
java -jar examples/spring-boot/target/spring-shop-1.0-SNAPSHOT.jar \
  --rankkit.mode=distributed \
  --spring.kafka.bootstrap-servers=127.0.0.1:9092 \
  --spring.data.redis.url=redis://127.0.0.1:6379
```

It prints the same `Personalized:` line. This time, every item and event travels through Kafka into Redis before the ranking.

### 4.6 Run the tests

```sh
./mvnw verify                        # all modules: 35 tests run, 3 skipped
./mvnw -pl rankkit-core verify       # just the engine: no AI model, no servers

# all 38, against servers on your laptop
./mvnw verify -Drankkit.redis.it=true \
  -Drankkit.redis.uri=redis://127.0.0.1:6379 \
  -Drankkit.kafka.bootstrap=127.0.0.1:9092

# the Redis test in a throwaway container (needs a container runtime that Testcontainers can reach)
./mvnw -pl rankkit-redis -am test -Drankkit.redis.it=true
```

`-pl` builds only the listed module; `-am` also builds the modules it depends on. The integration tests create their own randomly named applications and topics. Point them only at test servers, never at real data.

### 4.7 Troubleshooting

| You see | What it means | What to do |
|---|---|---|
| `SLF4J(W): No SLF4J providers were found.` or `SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder"` | A library wants to log through SLF4J, and no logging backend is installed | Nothing. It's harmless, and Spring Boot apps include a backend. |
| A warning that mentions `io.netty.resolver.dns.macos` | The Redis client suggests an optional macOS helper | Nothing, for local use. |
| `Redis connection unavailable at startup; will retry on access` | RankKit couldn't reach Redis when it started | Start Redis. Until then, `rankDetailed` returns your original order with `STORAGE_UNAVAILABLE`. |
| `Kafka topics are not ready` | A write was sent before `KafkaRankKit.ready()` completed | Wait for `ready()` before writing. |
| `RejectedExecutionException` | The write queue or the area for waiting events (1,024 each) is full | Let earlier writes finish, then retry with the same event ID. |
| `RankKit for application 'shop' is closed` | You used an instance after `close()` | Create one instance at startup and keep it open. |
| `occurredAt ... is older than the history window` | The event is more than 90 days old | It can't affect rankings. Skip it, or configure a longer `historyWindow`. |
| Your IDE flags `.applicationId(...)` or `.embedder(...)` as missing | Lombok isn't running in the IDE | Enable annotation processing. Maven builds aren't affected. |
| `warnings found and -Werror specified` | The build treats every compiler warning as an error | Fix the warning printed just above it. |
| `UnsatisfiedLinkError ... onnxruntime.dll` on Windows | The JDK ships an old `msvcp140.dll` | Update to a recent JDK build. |
| The first ranking takes a second or two | The model (about 90 MB) and native libraries are loading | Normal. It happens once per process. |

## 5. How your application sends data

Your application talks to RankKit through one interface, [`RankKit`][rk]. Everything in this section works the same way in all three modes unless a note says otherwise.

### 5.1 Create one instance per application

Plain Java:

```java
RankKit rankKit = RankKit.builder()
        .applicationId("shop")                       // required: keeps your data apart from other apps
        .weight(Action.of("add-to-cart"), 4)         // optional: add an action or change a weight
        .halfLife(Duration.ofDays(14))               // optional: how fast interests fade
        .historyWindow(Duration.ofDays(90))          // optional: how far back events count
        .historyLimit(100)                           // optional: events kept per user
        .missingItemTimeout(Duration.ofMinutes(1))   // optional: how long events wait for unknown items
        .build();                                    // finds the MiniLM model automatically

// ... use rankKit for the whole life of your application ...

rankKit.close();                                     // finishes queued writes and frees the model
```

More builder options: `.embedder(...)` (your own model), `.scoringStrategy(...)` (your own scoring), `.storage(...)` (Redis), `.onMissingItem(...)` (a callback for events whose item never arrives) and `.clock(...)` (a fixed clock, for tests).

Spring Boot: add the starter dependency and two properties, then inject `RankKit` wherever you need it ([section 10](#10-the-spring-boot-starter)):

```yaml
rankkit:
  application-id: shop
  mode: local          # or: distributed
```

Create **one** instance at startup and share it between threads. Each instance loads the model into memory and starts its own background threads.

### 5.2 Describe your catalog: `indexItem`

```java
rankKit.indexItem("P101", "Mechanical Gaming Keyboard. RGB lighting, hot-swappable switches.");
```

| Argument | What to send | Tips |
|---|---|---|
| `itemId` | Your stable ID for the item, such as a SKU or an article slug | Not blank. Use the same ID later in `track` and `rank`. Don't reuse an ID after `removeItem`. |
| `text` | A description of what the item *is* | A name plus a short description or category works well. The model reads at most 256 tokens, roughly 200 words, and ignores the rest. It was trained mostly on English. |

When to call it: once for every existing item, from a startup or backfill job, and then whenever an item is created or its description changes. Indexing the same ID again replaces its vector.

```java
// A simple backfill. Waiting for each item tells you whether it worked.
for (Product p : productRepository.findAll()) {
    rankKit.indexItem(p.getSku(), p.getName() + ". " + p.getDescription())
           .toCompletableFuture().get(30, TimeUnit.SECONDS);
}
```

Durable mode only: `indexRevision(id, revision, text)` also stores a copy of that exact version, which never changes afterwards, and `trackRevision(...)` records an event against it. A profile can then use the description the user actually saw, even after the item's text is edited.

### 5.3 Record what users do: `track`

```java
rankKit.track("order-981:P101", "user-42", "P101", Action.PURCHASE);   // it happened just now
rankKit.track("view-55", "user-42", "P102", Action.VIEW,
              Instant.parse("2026-12-19T08:30:00Z"));                 // it happened earlier
```

| Argument | What to send | Tips |
|---|---|---|
| `eventId` | An ID that's unique among this user's events | If you retry, send the **same** ID and RankKit ignores the repeat. Combining a source ID with the item (`order-981:P101`) works well. |
| `userId` | Your internal user ID | Use an opaque ID, not an email address or a name. |
| `itemId` | The item the user acted on | If it isn't indexed yet, RankKit waits for it ([6.7](#67-events-for-items-that-arent-indexed-yet)). |
| `action` | `Action.VIEW`, `Action.SAVE`, `Action.PURCHASE` or `Action.of("your-action")` | A custom action needs a configured weight; otherwise `track` throws `IllegalArgumentException`. |
| `occurredAt` (optional) | When it actually happened | Use the original time when importing history or forwarding older events. It must be within the history window and no more than 5 minutes in the future. |

Where to call it: in the code that handles the action, such as a "save" button handler, or in a listener that forwards events your application already publishes. The Spring example's [`Orders`][shop-orders] listener shows that pattern.

### 5.4 Get a ranking: `rank` and `rankDetailed`

```java
List<Product> matches = productRepository.search("gaming");         // your objects, your filters
List<Product> ordered = rankKit.rank("user-42", matches, Product::getSku);
```

- You pass **your own objects**, plus a function that returns each one's item ID (`Product::getSku`). RankKit never needs to know what a `Product` is.
- You get back a **new, unmodifiable list containing exactly the same objects**, duplicates included. The list you passed in isn't changed.
- `rank` never waits for indexing, model inference or Kafka. It only reads stored numbers and does arithmetic.

`rankDetailed` returns a [`RankResult`][result] with two extra fields:

| `reason` | Meaning | The order you get |
|---|---|---|
| `PERSONALIZED` | The user has a usable profile | Indexed items sorted by how well they match; items that aren't indexed keep their slots |
| `COLD_START` | A new user, no events in the history window, or interests that cancel each other out | Your original order |
| `STORAGE_UNAVAILABLE` | Redis was down or slower than its timeout | Your original order |

`scoredCount` says how many items were actually scored.

With Redis, you can rank at most 1,000 candidates per call. Rank the top of your search results, not your whole catalog.

### 5.5 Remove data: `removeItem` and `eraseUser`

```java
rankKit.removeItem("P999");     // a discontinued item: delete its vector and its effect on profiles
rankKit.eraseUser("user-42");   // a user asked to be forgotten: delete their profile and history
```

Both **retire the ID**: later `indexItem` or `track` calls that use it fail. This is logical deletion; [section 9](#9-deleting-rebuilding-and-rolling-back) explains what remains in Kafka and Redis.

### 5.6 What "done" means for a write

Every write method returns a `CompletionStage<Void>`, a receipt that completes later.

| Mode | It completes successfully when... | It fails when... |
|---|---|---|
| Local or Redis | The write has been applied, or the event is parked waiting for its item | The queue is full, the model fails, the ID is retired, or Redis returns an error |
| Kafka | Kafka has durably stored the message | The topics aren't ready, or the broker is unreachable |

In Kafka mode, *stored* isn't the same as *visible*. An item becomes rankable only after RankKit's consumer has processed it, which you can check with `lag()`.

Watch the receipt, so failures don't go unnoticed:

```java
rankKit.track(eventId, userId, itemId, Action.SAVE)
       .whenComplete((ignored, error) -> {
           if (error != null) {
               log.warn("RankKit could not record the event", error);
           }
       });
```

In demos and batch imports you can simply wait: `stage.toCompletableFuture().get(30, TimeUnit.SECONDS)`. One rule: never wait for a RankKit write *inside the callback* of another RankKit write. Local writes run on a single thread, so that thread would end up waiting for itself.

### 5.7 Helper methods

The `RankKit` interface has a few more methods. Applications rarely need them; RankKit's own Kafka and recovery code uses most of them.

| Method | Returns |
|---|---|
| `applicationId()` | The application ID this instance was built with |
| `stats()` | Counters for monitoring ([section 11](#11-watching-it-work-stats-metrics-and-benchmarks)) |
| `isIndexed(itemId)` | Whether the item has a vector right now |
| `isRemoved(itemId)`, `isErased(userId)` | Whether the ID has been retired |
| `isEmpty()` | Whether nothing at all is stored yet |
| `historyStart()` | The oldest time an event may have and still count: now minus the history window |
| `similarities(userId, itemIds)` | The raw cosine similarity of each indexed item, for checking a rebuild. It's not a ranking. |

`KafkaRankKit` adds `ready()`, `lag()`, `retries()`, `deadLetters()`, `indexRevision(...)` and `trackRevision(...)`; [section 8](#8-durable-mode-kafka-and-redis) explains them.

### 5.8 Checklist

- One instance per application ID, closed at shutdown.
- IDs must not be blank. With Redis or Kafka, the application ID may only use letters, digits, `.`, `_` and `-`.
- Retries reuse the same event ID and the original time.
- Index an item before, or soon after, the events that mention it. Events wait up to 1 minute by default (10 seconds by default in plain Java Kafka mode).
- Watch write receipts for failures.
- With Redis, rank at most 1,000 candidates per call.
- Never reuse a removed item ID or an erased user ID.

## 6. Inside RankKit: local mode, step by step

A library starts running when your code calls it. These are the entry points in this repository:

| Entry point | Starts in |
|---|---|
| Your application | Your own code, calling `RankKit.builder()` |
| Plain Java demo | [`LocalPreview.main`][preview-main] |
| Spring Boot shop | [`Shop.main`][shop-main], which starts Spring; Spring then runs [`RankKitAutoConfiguration`][autoconf] |
| Tests | JUnit calls each `@Test` method |
| Benchmarks | `main` in [`Load`][bench-load] and [`Quality`][bench-quality], or JMH for [`ScoringBenchmark`][bench-jmh] |

Whichever you start from, local mode runs mostly through three classes: [`RankKit.Builder`][builder], [`DefaultRankKit`][drk] and [`MemoryStore`][mem]. A good reading order: [`RankKit`][rk] (the API), [`Builder.build`][build], [`DefaultRankKit.indexItem`][drk-index], [`track`][drk-track], [`updated`][drk-updated], [`Profile.compute`][profile-compute], then [`rankDetailed`][drk-rank].

In the diagrams below, `File.java:123` means line 123 of that file.

### 6.1 Startup: from `builder()` to a running engine

```
your code: RankKit.builder().applicationId("shop").build()
  RankKit.builder()                            RankKit.java:61    a Builder with default settings
  Builder.build()                              RankKit.java:315
    Checks.requireNonBlank(applicationId)      Checks.java:11     reject bad input immediately
    no embedder given? ServiceLoader finds one (built into Java)
      -> new MiniLmEmbedder()                  MiniLmEmbedder.java:30   loads the tokenizer and model (6.3)
    check model.dimensions() >= 1              (384 for MiniLM)
    new Settings(...)                          Settings.java:8    all configuration in one record
    storage.open(new RankStore.Context(...))   RankStore.java:16  default: MemoryStore::new
    new DefaultRankKit(settings, store)        DefaultRankKit.java:26
      sets up the pool "rankkit-writes"        DefaultRankKit.java:43   1 thread, queue of 1,024
      sets up the pool "rankkit-deadlines"     DefaultRankKit.java:49   timers
```

Things to notice:

- **Defaults** are the builder's field values: weights of 1, 3 and 5; a 14-day half-life; a 90-day window; 100 events per user; similarity scoring; the system clock; memory storage; and a 1-minute missing-item timeout.
- **How the model is found:** if you didn't call `.embedder(...)`, Java's `ServiceLoader` looks on the classpath for a file named [`META-INF/services/io.github.linlance07.rankkit.Embedder`][svc]. `rankkit-onnx` ships that file, containing the class name `io.github.linlance07.rankkit.onnx.MiniLmEmbedder`, so Java creates one. That's why adding the dependency is enough. Without it, `build()` fails with "Supply an embedder or add rankkit-onnx".
- **Who closes the model:** a model RankKit found itself is closed with RankKit. A model you passed in is yours to close. `Settings.ownsEmbedder` records which case applies.
- **Lombok:** the builder's simple setters (`applicationId`, `storage`, `embedder`, `scoringStrategy`, `clock` and `onMissingItem`) are generated at compile time by `@Setter` and `@Accessors(fluent = true)`. `@NonNull` makes all of them except `applicationId` reject `null` immediately; `build()` checks the application ID. Methods that validate their input, such as `weight` and `halfLife`, are written by hand.
- **Threads start lazily:** the pools are created here, but each starts its thread only when its first task arrives.

### 6.2 `indexItem`: from text to a stored vector

```
your thread                                     "rankkit-writes" thread
-----------                                     -----------------------
DefaultRankKit.indexItem("P101", text)
  (DefaultRankKit.java:144)
  check itemId and text aren't blank
  submit(task)  (DefaultRankKit.java:306) ----> task:
  returns a CompletionStage immediately           item ID retired? -> fail "Retired item ID"
                                                  settings.embedder().embed(text)     MiniLmEmbedder.java:94
                                                  toUnitVector(vector, itemId)        DefaultRankKit.java:453
                                                  store.put("P101", unitVector)       MemoryStore.java:42
                                                  events waiting for "P101"? apply them (6.7)
                                                the stage completes, or fails with the error
```

[`submit`][drk-submit] hands the task to the single `rankkit-writes` thread through `CompletableFuture.runAsync`. If 1,024 tasks are already queued, the task is rejected and you get an already-failed stage (`RejectedExecutionException`). Every failure adds one to the `failedWrites` counter.

[`toUnitVector`][drk-unit] refuses a vector that's `null`, the wrong length, contains `NaN` or infinity, or is all zeros. A broken custom model therefore fails the indexing call instead of quietly corrupting rankings. Otherwise, it scales the vector to length 1.

Why do all writes run on one background thread?

1. **Ranking stays fast.** Inference takes a few milliseconds and never blocks a page request.
2. **Order is preserved.** One instance applies writes in the order you submitted them.
3. **Overload is visible.** The queue is bounded, so a flood of writes fails clearly instead of using unlimited memory.

### 6.3 Inside the model: `MiniLmEmbedder`

[`MiniLmEmbedder`][mini] turns text into 384 numbers in four steps. These are the real values for "Mechanical Gaming Keyboard".

**1. Tokenize.** A Hugging Face tokenizer, used through the DJL library, lowercases the text, splits it into word pieces, adds the special markers `[CLS]` and `[SEP]`, and looks up each piece's ID:

```
tokens           [CLS]  mechanical  gaming  keyboard  [SEP]
input_ids          101        6228   10355      9019    102
attention_mask       1           1       1         1      1    (1 = real token, 0 = padding)
token_type_ids       0           0       0         0      0    (which sentence; always 0 here)
```

Its settings ([`MiniLmEmbedder.java:41`][mini-tok]) cut text off at 256 tokens and add no padding.

**2. Run the network.** ONNX Runtime receives the three arrays and returns `last_hidden_state`: one 384-number vector *per token*, here shaped `[1, 5, 384]`. The session is created once, in the constructor, from the roughly 90 MB `all-minilm-l6-v2.onnx` file. That file lives inside the LangChain4j JAR; RankKit uses that JAR only for its model files. Each inference uses one CPU thread.

**3. Pool.** [`pool`][mini-pool] adds up the token vectors, skipping padding positions where the mask is 0, to get one vector for the whole text.

**4. Normalize.** It divides that vector by its length, leaving a unit vector. (The usual recipe averages first, but normalizing cancels the division, so the code skips it.)

The keyboard's first 5 numbers out of 384: `[0.0051, -0.0570, 0.0044, -0.0932, -0.1033, ...]`.

Real cosine similarities between the demo products:

| | Keyboard | Mouse | Shoes |
|---|---:|---:|---:|
| **Mechanical Gaming Keyboard** | 1.0000 | 0.4918 | 0.1617 |
| **Wireless Gaming Mouse** | 0.4918 | 1.0000 | 0.0979 |
| **Running Shoes** | 0.1617 | 0.0979 | 1.0000 |

The model has never seen these products. It learned from about a billion pairs of sentences that "gaming keyboard" and "gaming mouse" are related.

Safety details:

- The constructor checks that the model has the expected inputs and a 384-wide output before using it.
- `embed` is `synchronized`, so one model object runs one inference at a time.
- `close()` frees the native session and the tokenizer's memory.
- `new MiniLmEmbedder(path)` loads a trusted folder containing `model.onnx` and `tokenizer.json` instead of the bundled files. It never downloads anything.

### 6.4 `track`: from an event to an updated profile

```
your thread                                          "rankkit-writes" thread
-----------                                          -----------------------
DefaultRankKit.track(event, user, item, action, time)
  (DefaultRankKit.java:167)
  IDs not blank? action has a weight?
  time no more than 5 minutes ahead? inside the window?
  (any failure here throws an exception right away)
  new Interaction(event, user, item, action, time)   Interaction.java:6
  submit(task)  -----------------------------------> task:
                                                       user erased or item removed? -> fail
                                                       event now outside the window? -> fail
                                                       item indexed? (store.items([item]))
                                                         yes -> apply(interaction)       DefaultRankKit.java:320
                                                                  store.update(user, s -> updated(s, interaction))
                                                                  MemoryStore.java:59 (ConcurrentHashMap.compute)
                                                         no  -> defer(interaction)       DefaultRankKit.java:324 (6.7)
```

The heart of it is [`updated(state, added)`][drk-updated], which builds the user's new state:

1. **Skip duplicates.** If the event ID is already in the user's history, or in the list of recently evicted events, return the state unchanged. This is what makes retries safe.
2. **Merge** the new event into the history.
3. **Expire** events older than the history window.
4. **Sort** by event time, then by event ID, so arrival order never matters.
5. **Trim** to the newest 100 events (`historyLimit`). Trimmed events move to an `evicted` list that remembers as many more event IDs as the history limit, so late retries of those are ignored too.
6. **Recompute the profile** with [`Profile.compute`][profile-compute].
7. **Return** a new [`UserState`][userstate] (history, evicted, profile). If nothing is left, return `null`: the user is forgotten and becomes a cold start again.

`UserState` and `Profile` are immutable records. Each update builds new ones instead of changing the old ones, so a ranking that's reading at the same moment never sees a half-finished update.

### 6.5 The profile math, with numbers

For every event in the history:

```
weight   = actionWeight × 2^(−age / halfLife)        where age = now − event time
profile += weight × itemUnitVector
```

`norm` is the profile's length. Ranking uses only the profile's **direction**: an item's score is its cosine similarity with the profile, which is the dot product of the two vectors divided by `norm` ([`Profile.similarity`][profile-sim]).

Here's a toy example with two-number vectors, using the same numbers as the tests ([`PersonalizationTest`][test-pers]). Gaming items point along `(1, 0)` and shoes along `(0, 1)`.

| Events (all just now, unless stated) | Profile | Mouse `(1, 0)` | Shoes `(0, 1)` | Order |
|---|---|---:|---:|---|
| Save shoes (3), view keyboard (1) | (1, 3) | 1/√10 = 0.32 | 3/√10 = 0.95 | shoes, mouse |
| ...then also save the keyboard (3) | (4, 3) | 4/5 = **0.80** | 3/5 = 0.60 | **mouse**, shoes |
| View keyboard (1), save shoes 28 days ago (3 × ¼) | (1, 0.75) | 0.80 | 0.60 | mouse, shoes |

The last row shows decay: 28 days is two half-lives, so the old save counts 3 × ½ × ½ = 0.75.

With the real model and one saved keyboard, the profile is 3 × the keyboard's vector. The mouse therefore scores 0.4918 and the shoes 0.1617: exactly the keyboard row of the similarity table in 6.3.

Why doesn't the profile go stale between events? As time passes, *every* event's weight shrinks by the same factor, so the profile's direction, the only thing ranking uses, stays the same. The profile needs recomputing only when a new event arrives or an old one leaves the window.

If a user likes two exactly opposite things equally, the sum is close to zero. When its length is below one millionth of the total weight, `Profile.compute` marks it as unusable, and the user is treated as a cold start.

### 6.6 `rank`: from a list to a personalized list

```
your thread only; it never waits for the writer:
DefaultRankKit.rankDetailed(user, candidates, idFunction)          DefaultRankKit.java:206
  1. copy the candidates; get each one's ID; reject null or blank IDs
  2. store.read(user, ids, refresh) -> Snapshot(profile, vectors)  MemoryStore.java:64
  3. no profile, or an unusable one? -> RankResult(your order, COLD_START, 0)
  4. for each candidate whose item has a vector:
        similarity = profile.similarity(vector)                    Profile.java:59
        score = scoringStrategy.score(new Candidate(id, position, similarity))
        the score must be a finite number
  5. sort the scored candidates by score, highest first (a stable sort)
  6. put them back only into the slots that held scored candidates
  7. return RankResult(new list, PERSONALIZED, number scored)
```

Step 6 with the demo's numbers: the original list is `[shoes, new arrival, mouse]`. Slots 0 and 2 hold scored items, and the best-first order is `mouse, shoes`. So slot 0 gets the mouse, slot 2 gets the shoes, and the unscored new arrival stays in slot 1: `[mouse, new arrival, shoes]`.

Why do only scored slots move? Your original order often means something, such as search relevance or a promotion. RankKit reorders only the items it understands.

A **stable** sort keeps your relative order for items with exactly the same score.

**Custom scoring.** A [`ScoringStrategy`][scoring] receives each [`Candidate`][candidate] (`itemId`, original `position` and `similarity`) and returns a number. For example, this keeps your top results near the top while still personalizing:

```java
RankKit.builder()
        .applicationId("shop")
        .scoringStrategy(c -> c.similarity() - 0.01 * c.position())
        .build();
```

Each call also adds one to the `personalized`, `coldStarts` or `storageFallbacks` counter ([`stats`][drk-stats]).

### 6.7 Events for items that aren't indexed yet

Catalog updates and user events often come from different places, so an event can mention an item RankKit hasn't seen yet. Instead of dropping the event, RankKit parks it:

```
track(...) on the writer: item not found -> defer(event)                 DefaultRankKit.java:324
   waiting[(user, eventId)] = Pending(event, timer)
   a timer on "rankkit-deadlines" fires after missingItemTimeout (1 minute by default)

then either: indexItem(item) on the writer -> applyPending(...)          DefaultRankKit.java:375
   cancel the timer and apply the event as usual

or: the timer fires first -> expire(...)                                  DefaultRankKit.java:392
   reportMissing -> your onMissingItem(userId, eventId) callback         DefaultRankKit.java:398
   (the default logs a warning without the IDs), and failedWrites + 1
```

- At most 1,024 events can wait at once; beyond that, `track` stages fail.
- A retry of an event that's already waiting isn't added twice.
- With Redis, another instance of your app may index the item. A checker looks the waiting items up in Redis every 200 ms (`scheduleRemoteCheck`).
- On `close()`, events that are still waiting are reported through the same callback.

Note that the `track` receipt completes successfully once the event is parked. You find out about a timeout only through `onMissingItem`.

### 6.8 Threads: who does what

| Thread | Created by | Runs |
|---|---|---|
| Your request thread | You | `rank` and `rankDetailed`, input validation, handing writes to the queue |
| `rankkit-writes` (1) | `DefaultRankKit` | Every write: embedding, profile updates, removals |
| `rankkit-deadlines` (1) | `DefaultRankKit` | Missing-item timers, and Redis checks for waiting items |
| `rankkit-redis-read` (2) | `RedisStore` | Redis reads, so `rank` can stop waiting at its deadline |
| `rankkit-kafka` (2) | `KafkaRankKit` | Topic setup, then the catalog consumer and the interaction consumer |
| Network threads | The Kafka and Redis client libraries | Talking to the servers |

The memory store keeps users in a `ConcurrentHashMap`, so readers never see a half-written entry. Counters are `LongAdder`s, which stay fast when many threads update them. All RankKit threads are daemon threads, so they never keep the JVM running after your `main` method ends.

### 6.9 Shutdown: `close()`

```
DefaultRankKit.close()                      DefaultRankKit.java:268
  refuse if called from a RankKit thread (it would wait for itself)
  drainAndClose()                           DefaultRankKit.java:275
    stop accepting writes, and wait for queued writes to finish
    stop the timer thread
    report each still-waiting event through onMissingItem
    close the store
    close the model, if RankKit found it itself
```

After `close()`, calls such as `indexItem`, `track` and `rank` throw `IllegalStateException`. `stats()` still works, and calling `close()` again does nothing. In a small program, use try-with-resources (`try (RankKit kit = ...) { ... }`); in Spring Boot, Spring calls `close()` for you.

## 7. Shared mode: Redis

### 7.1 Why, and how it plugs in

In local mode each Java process has its own memory, so two copies of your app would know different things about the same user. Redis gives every copy one shared store.

```java
RankKit kit = RankKit.builder()
        .applicationId("shop")
        .storage(new RedisStorage(RedisURI.create("redis://127.0.0.1:6379"),
                                  "minilm-l6-v2-1.25.0", Duration.ofMillis(250)))
        .build();
```

[`RedisStorage`][redis-storage] holds only settings: the servers, whether they form a Redis Cluster, the key namespace, a model version and a timeout. It implements `RankStore.Factory`, so `build()` calls its `open(...)` method, which creates a [`RedisStore`][redis-store]. `DefaultRankKit` doesn't change at all: it talks to the `RankStore` interface and never knows Redis is involved.

When `RedisStore` is created, it:

1. checks the application ID;
2. builds the key prefix (7.2);
3. creates a client from the Lettuce library, either for one server (optionally found through Sentinel) or for a Redis Cluster, with connect and command timeouts equal to your timeout;
4. tries to connect right away. If that fails, it logs a warning and tries again on first use.

Sentinel and Cluster are Redis's high-availability setups. For a Cluster, use the full constructor: `new RedisStorage(List.of(node1, node2), true, "rankkit", modelVersion, timeout)`. Use a `rediss://` URL for TLS, and keep passwords in environment variables or a secret store, not in code.

### 7.2 What's stored, and the key names

Every key starts with the same prefix. For the settings above:

```
rankkit:shop:995abdf0c54470b597c4cf6fbb0e0c3b5dacea407e1dccdb6bf47e3e426a30d8:
namespace  app          generation fingerprint (SHA-256)
```

The fingerprint ([`StateCodec.generation`][codec-gen]) is a hash of the storage format version, the model version, the vector size, the action weights, the half-life, the history window and the history limit. Change any of them, and RankKit automatically switches to fresh keys, so vectors from different models are never mixed. A new generation starts empty, so you re-index items and replay events.

| Key (after the prefix) | Value | Written by |
|---|---|---|
| `item:P101` | The item's vector: 1,565 bytes | `put`, from `indexItem` |
| `user:user-42` | Profile, history and evicted event IDs: 1,614 bytes with one event | `update`, from `track` |
| `user:user-7`, empty | "This user was erased" marker | `erase` |
| `removed:P999`, empty | "This item was removed" marker | `remove` |

Values use a compact binary format, written by [`StateCodec`][codec]:

```
item:  [format=1: 4 bytes][model version: 2 + n bytes][dimensions=384: 4 bytes][384 numbers: 1,536 bytes]
user:  [same header][profile: 1,536 bytes][norm: 8 bytes]
       [number of history events], then for each: event ID, item ID, action, seconds, nanoseconds
       [number of evicted events], then the same for each
```

When reading, the header must match the current format, model version and size. Otherwise, RankKit raises an error instead of decoding nonsense.

User keys have a TTL: they expire once their newest event leaves the history window, so inactive users clean themselves up. Item keys and markers don't expire.

### 7.3 Writes: compare-and-set in a Lua script

Two app instances can update the same user at the same moment. Done naively, one would overwrite the other's event. [`RedisStore.update`][redis-update] avoids that with **optimistic concurrency**: read, compute, and write only if nobody changed the value in between.

```
repeat up to 16 times:
  previous = GET the user's key
  previous is the erased marker? -> stop; the user stays erased
  next = updated(previous, new event)        (the same logic as in local mode)
  next is unchanged (a duplicate)? -> done, nothing to write
  run the script: "if the key still equals previous, SET it to next with a TTL"
  the script says yes -> done
  the script says no  -> another instance wrote first; try again with its result
still failing after 16 tries -> the write fails
```

The script itself, [`COMPARE_AND_SET`][redis-cas]:

```lua
local old = redis.call('GET', KEYS[1])
if old == '' then return 0 end                          -- erased users stay erased
if (old or '') ~= ARGV[1] then return 0 end             -- changed since we read it: retry
if ARGV[2] == '' then
  redis.call('DEL', KEYS[1])                            -- nothing left: delete the user
else
  redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])    -- write, with an expiry in milliseconds
end
return 1
```

Redis runs a Lua script without letting any other command in between, so the check and the write happen as one step. Everything about a user is in a single key, which also keeps this working in Redis Cluster, where different keys may live on different servers.

### 7.4 Reads: one round trip, with a deadline

```
DefaultRankKit.rankDetailed -> RedisStore.read(user, ids)           RedisStore.java:228
  more than 1,000 IDs? -> IllegalArgumentException
  hand snapshot(...) to the "rankkit-redis-read" pool (2 threads, queue of 32)
  wait at most `timeout`, such as 250 ms
     snapshot:                                                       RedisStore.java:262
       MGET user:user-42 item:P103 item:P102      <- one round trip for everything (prefix omitted)
       decode the user state and the vectors
       oldest event outside the window? update() to drop it (rare)
       -> Snapshot(profile, vectors)
```

`MGET` fetches many keys in one request. In Cluster mode, Lettuce splits it by server automatically.

### 7.5 When Redis is down or slow

| What happens | What `rankDetailed` does |
|---|---|
| The read takes longer than `timeout` | Stops waiting, and returns your original order with `STORAGE_UNAVAILABLE` |
| The connection is refused or lost | The same |
| The read pool is full (overload) | The same |
| Redis rejects a command, for example because of missing permissions, or the stored data has the wrong format | Throws an exception: that's a bug to fix, not an outage to hide |

While Redis is down, writes fail their receipts. When it comes back, Lettuce reconnects on its own, and personalization resumes without restarting your app. During development, a test checked that a stalled server falls back within the timeout, and a manual check confirmed that a running app personalized again after Redis restarted.

## 8. Durable mode: Kafka and Redis

### 8.1 Why add Kafka?

With Redis alone, a write sitting in RankKit's queue is lost if the process crashes, and if Redis loses its data, there's nothing to rebuild the profiles from. Kafka keeps a durable log of every catalog change and user event:

- A write is confirmed once Kafka has stored it, not when it reaches one process's memory.
- If a consumer crashes, it resumes from the last message it confirmed.
- The full log lets you rebuild Redis from scratch ([section 9](#9-deleting-rebuilding-and-rolling-back)).

### 8.2 The shape of durable mode

[`KafkaRankKit`][krk] implements the same `RankKit` interface. It wraps a Redis-backed `DefaultRankKit` called the **projection**, because Redis becomes a projection, or summary, of the Kafka log.

```
                  your app
          writes  |       ^  rank
                  v       |
       +-----------------------------+
       | KafkaRankKit                |   writes go to Kafka; rank goes straight to the projection
       +-----------------------------+
          | publish          ^  2 consumer threads apply each message
          v                  |
       Kafka topics ---------+
         rankkit.shop.items           keyed by item ID
         rankkit.shop.interactions    keyed by user ID
         rankkit.shop.dead-letter     messages that couldn't be applied
                             |
                             v
       +-----------------------------+        +-------+
       | DefaultRankKit (projection) | <----> | Redis |
       +-----------------------------+        +-------+
```

```java
RankKit projection = RankKit.builder()
        .applicationId("shop")
        .storage(new RedisStorage(RedisURI.create("redis://127.0.0.1:6379"),
                                  "minilm-l6-v2-1.25.0", Duration.ofMillis(250)))
        .build();
KafkaRankKit kit = new KafkaRankKit(projection,
        new KafkaSettings(Map.of("bootstrap.servers", "127.0.0.1:9092")), "v1");
kit.ready().toCompletableFuture().get(30, TimeUnit.SECONDS);   // wait until the topics are checked
```

`KafkaRankKit` owns the projection and closes it when it closes.

### 8.3 Startup

```
new KafkaRankKit(projection, settings, "v1")              KafkaRankKit.java:54
  topic names = prefix + app: rankkit.shop.*              Topics.java:19
  create a producer (acks=all, idempotence on) and an admin client
  rankkit-kafka thread 1 runs initialize()                KafkaRankKit.java:92
     Topics.ensure(): create the 3 topics if missing      Topics.java:69
        (3 partitions, 1 replica, keep messages forever),
        then check partitions, replicas and retention
     start rankkit-kafka thread 2: consume("rankkit.shop.items")        <- catalog consumer
     ready() completes
     thread 1 continues with consume("rankkit.shop.interactions")       <- interaction consumer
```

`acks=all` means the broker confirms only after every in-sync copy has the message, and idempotence stops the producer's own retries from creating duplicates. If the broker is unreachable, `initialize` keeps retrying, pausing 500 ms between attempts. Meanwhile, writes fail with "Kafka topics are not ready", and ranking keeps working, because it needs only Redis. A problem that retrying can't fix, such as an existing topic with the wrong number of partitions, fails `ready()` instead, and every later write fails with the same error.

### 8.4 Sending: from `track` to a Kafka message

```
KafkaRankKit.track("event-1", "user-42", "P101", SAVE, time)   KafkaRankKit.java:185
  trackRevision(..., revision = null)                          KafkaRankKit.java:189
  Message.interaction(...)                                     Message.java:18
  publish(interactions topic, message)                         KafkaRankKit.java:194
    the topics must be ready
    message.encode(): check the fields, convert to JSON
    producer.send(key = "shop:user-42", value = the JSON)
    the receipt completes when Kafka confirms
```

What Kafka actually stores (real output, one line each):

```
topic rankkit.shop.interactions, key shop:user-42
{"schema":1,"type":"interaction","item":"P101","revision":null,"text":null,"user":"user-42","event":"event-1","action":"save","time":"2026-12-20T10:00:00Z"}

topic rankkit.shop.items, key shop:P101
{"schema":1,"type":"item","item":"P101","revision":null,"text":"Mechanical Gaming Keyboard","user":null,"event":null,"action":null,"time":"2026-12-20T09:00:00Z"}
```

The four message types are `item` and `remove` on the items topic, and `interaction` and `erase` on the interactions topic. Every message carries `"schema":1`, so a future format could be told apart.

Why the key matters: Kafka sends messages with the same key to the same partition and keeps them in order. Keying events by user means one consumer processes each user's events in order, while different users spread across partitions.

### 8.5 Receiving: from a Kafka message to Redis

Each consumer runs this loop ([`consume`][krk-consume]):

```
consumer group rankkit.shop.v1.catalog (or rankkit.shop.v1.events)
settings: start from the oldest message, commit manually, one message per poll

loop:
  record = poll()
  process(record)      apply it to the projection, and wait until Redis has it
  commitSync()         only now record "processed up to here"
```

[`process`][krk-process] decides what to do with each message:

```
decode the JSON; the key and topic must match the type     else dead-letter "invalid-record"
erase       -> projection.eraseUser(user)
remove      -> projection.removeItem(item)
the item was removed? -> skip the message (an item, or an event about that item)
item        -> projection.indexItem(id, text), plus the revision copy if there is one
interaction -> skip if the user was erased, or the event is older than the history window
               wait until the item is indexed, checking every 50 ms, for up to itemWait (10 s)
                  not indexed in time -> dead-letter "missing-item"
               projection.track(...)    an unknown action, for example -> dead-letter "invalid-interaction"
```

`process` waits for the projection's receipt, so the offset is committed only after the change is safely in Redis.

### 8.6 Crashes, duplicates and dead letters

- **At-least-once delivery.** If the process dies after writing to Redis but before committing the offset, Kafka delivers the message again after a restart. RankKit applies it again, and `updated()` sees the same event ID and ignores it. Each event therefore counts once. The test `replaysUncommittedWriteAndHandlesOutOfOrderAndPoisonMessages` simulates exactly this.
- **Errors.** If processing fails, for example because Redis is down, the consumer closes, waits 500 ms, rejoins its group and resumes from the last committed offset. It never skips a message. The `retries` counter records these restarts, along with each 50 ms check while a message waits for its item.
- **Dead letters.** A message that can never succeed, such as invalid JSON, an unknown action or an item that never arrives, is copied to `rankkit.shop.dead-letter` with two headers: `source` (`topic:partition:offset`) and `reason`. Then its offset is committed, so it doesn't block everything behind it. Inspect, fix and republish such messages yourself.
- **Order across topics.** Items and interactions are separate topics read by separate consumers, so an interaction can arrive before its item. The `itemWait` loop handles that.
- **Lag.** [`lag()`][krk-lag] adds up, for every partition of both topics, the latest offset minus the committed offset. Zero means everything Kafka has accepted is visible in Redis. The Spring shop waits for zero before ranking.

There's a speed trade-off: processing one message per poll and committing after each one is simple and safe, but slow. The benchmark indexed about 86 items per second this way, model inference included. Batching would be faster, but more complex.

### 8.7 Ranking never touches Kafka

[`KafkaRankKit.rankDetailed`][krk-rank] just calls `projection.rankDetailed(...)`: a Redis read, plus arithmetic. A Kafka outage never slows down or breaks a ranking.

## 9. Deleting, rebuilding and rolling back

### 9.1 Deleting

| | Memory | Redis | Kafka mode |
|---|---|---|---|
| `removeItem(id)` | Delete the vector and its revisions, remember the ID as removed, and recompute every profile that used it | Set `removed:id`, delete the item keys, then scan the users and recompute affected profiles | Publish a `remove` message; the consumer applies it as in Redis |
| `eraseUser(id)` | Delete the user's state, remember the ID as erased, and cancel their waiting events | Set `user:id` to the empty "erased" marker | Publish an `erase` message |

Retired IDs are rejected from then on, and replaying old messages can't bring them back: `process` skips removed items and erased users.

What this is **not**: the bytes of old messages stay in Kafka, which keeps messages forever in this project, and may remain in Redis backups. It's logical deletion, not physical destruction of data. Don't put real personal data into this learning project.

### 9.2 Rebuilding from Kafka

If Redis loses its data, or you want new weights or a new model, you can rebuild every profile by replaying the Kafka log into a **new generation** while the old one keeps serving. [`Recovery`][recovery] manages this inside one process:

```
0. Put the active generation under a Recovery:
     recovery = new Recovery(active)                              active is a KafkaRankKit
1. While things are healthy, capture a few known-good results:
     checks = Recovery.Sample.capture(active, userId, candidateIds)   for some users
2. recovery.rebuild(emptyRankKit, "green", checks, timeout)       Recovery.java:45
     active.standby(empty, "green")       a new KafkaRankKit with new consumer groups
       the new groups must be unused, and every log must still start at offset 0
       replay the catalog first, then the interactions
     wait until lag is 0, with no dead letters
     every sample must give the same order, with similarities within 0.00001
     -> switch: recovery.current() now returns the new generation
     any failure -> close the candidate; the old generation stays current
3. recovery.rollback()   switch back to the old generation, if it's caught up
   recovery.finish()     close the old generation for good
```

Ask `recovery.current()` for the active instance on every request, instead of keeping a reference to it. The test `rebuildPreservesScoresAndDeletesAndKeepsTheOldGenerationOnMismatch` covers a bad rebuild (rejected), a good one (promoted), deletions surviving the replay, and a rollback.

## 10. The Spring Boot starter

### 10.1 How Spring finds RankKit

The starter JAR contains [a file][imports] at `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` holding one line: `io.github.linlance07.rankkit.spring.RankKitAutoConfiguration`.

At startup, Spring Boot reads every file with that name on the classpath and runs the classes listed. [`RankKitAutoConfiguration`][autoconf] is marked `@ConditionalOnMissingBean(RankKit.class)`: if you define your own `RankKit` bean, it steps aside completely.

### 10.2 Configuration

[`RankKitProperties`][props] reads everything under `rankkit.`. Spring maps names like `history-window` to `historyWindow`.

| Property | Default | Meaning |
|---|---|---|
| `rankkit.application-id` | None: required | Your app's ID: letters, digits, `.`, `_` and `-` |
| `rankkit.mode` | `local` | `local`, or `distributed` for Kafka and Redis |
| `rankkit.weights.<action>` | View 1, save 3, purchase 5 | For example, `rankkit.weights.add-to-cart: 4` |
| `rankkit.half-life` | `14d` | |
| `rankkit.history-window` | `90d` | |
| `rankkit.history-limit` | `100` | |
| `rankkit.missing-item-timeout` | `1m` | Also the Kafka consumer's wait in distributed mode, where 1 minute is the maximum |
| `rankkit.timeout` | `250ms` | Redis read deadline |
| `rankkit.model-dir` | The bundled model | A folder with a compatible `model.onnx` and `tokenizer.json` |
| `rankkit.model-version` | `minilm-l6-v2` | Part of the Redis fingerprint; change it when you change the model |
| `rankkit.generation` | `v1` | Part of the Kafka consumer group names and the Redis fingerprint |
| `rankkit.namespace` | `rankkit` | Prefix for Redis keys and Kafka topics |
| `rankkit.partitions`, `replicas`, `create-topics` | `3`, `1`, `true` | Kafka topic settings |

Invalid settings stop the app at startup with a message, for example a missing application ID or a weight of 0.

In distributed mode, server addresses come from the Spring settings your app may already have: `spring.kafka.bootstrap-servers`, and `spring.data.redis.url` (or host and port, Sentinel or Cluster). To put RankKit on different servers, use `rankkit.kafka.*` and `rankkit.redis.*` instead. Only addresses, TLS and login settings are reused; your app's own consumer groups and serializers are left alone.

### 10.3 What it creates

```
RankKitAutoConfiguration                         (skipped entirely if you define a RankKit bean)
  rankKitEmbedder          MiniLmEmbedder(model-dir)          unless you define an Embedder bean
  rankKitKafkaSettings     KafkaSettings                      distributed mode only, unless you define one
  rankKitStorage           RedisStorage                       distributed mode only, unless you define a RankStore.Factory
  rankKit                  local:       RankKit.builder()...build()
                           distributed: new KafkaRankKit(builder.storage(redis).build(), kafkaSettings, generation)
                           Spring calls close() on shutdown
  rankKitMetrics           Micrometer counters and gauges (section 11)
  rankKitHealthIndicator   Actuator health contributor "rankKit"
```

If you define a `ScoringStrategy` bean, it's used automatically. The health contributor reports `mode: local` in local mode; in distributed mode, it checks Redis, whether Kafka is ready, and the current lag.

### 10.4 The example shop, step by step

[`Shop.main`][shop-main], configured by [`application.yml`](../examples/spring-boot/src/main/resources/application.yml):

1. `SpringApplication.run` starts Spring. The starter builds `RankKit` from `rankkit.application-id: shop` and `mode: local`.
2. `context.getBean(RankKit.class)` gets it. In distributed mode, the shop waits for `ready()`.
3. It indexes the shoes, the mouse and the keyboard, then records that user `demo` saved the keyboard.
4. In distributed mode, it waits until `lag()` is 0, meaning everything is visible in Redis.
5. `kit.rank("demo", [shoes, mouse], Product::sku)` returns `[mouse, shoes]`.
6. The Spring context closes, and RankKit closes with it.

Started with `--shop.orders-topic=orders` (plus the Kafka address), the shop keeps running after the demo until you stop it. Its [`Orders`][shop-orders] listener reads lines such as `order-1,user-42,mouse,2026-12-20T10:00:00Z` from an existing topic. It uses its own consumer group, `rankkit-shop-orders`, and forwards each line as a purchase through `track`, waiting for RankKit to accept it before Spring commits the message. This is how you'd connect events your company already publishes.

### 10.5 In your own service: a sketch

This isn't in the repository. It shows what a typical web service might look like, and it needs `spring-boot-starter-web`:

```java
@RestController
class ProductController {
    private static final Logger log = LoggerFactory.getLogger(ProductController.class);
    private final RankKit rankKit;
    private final ProductRepository products;

    ProductController(RankKit rankKit, ProductRepository products) {
        this.rankKit = rankKit;
        this.products = products;
    }

    @GetMapping("/products")
    List<Product> search(@RequestParam String userId, @RequestParam String q) {
        List<Product> matches = products.search(q);               // your filters, stock and permissions
        return rankKit.rank(userId, matches, Product::getSku);    // the same products, personalized order
    }

    @PostMapping("/products/{sku}/save")
    void save(@PathVariable String sku, @RequestParam String userId, @RequestParam String requestId) {
        rankKit.track(requestId, userId, sku, Action.SAVE)        // returns immediately
               .whenComplete((ignored, error) -> {
                   if (error != null) {
                       log.warn("Could not record save", error);
                   }
               });
    }
}
```

To keep the catalog in sync, call `indexItem` when products are created or edited, plus once for every product from a startup job.

## 11. Watching it work: stats, metrics and benchmarks

`rankKit.stats()` returns a [`RankStats`][stats]:

| Field | Meaning |
|---|---|
| `personalized`, `coldStarts`, `storageFallbacks` | How many `rank` calls ended each way |
| `failedWrites` | Failed write receipts, events whose item never arrived, and rejected Kafka writes |
| `queueDepth` | Writes waiting in the queue right now (at most 1,024) |
| `pendingItems` | Events waiting for their item right now |
| `retries`, `deadLetters` | Kafka consumer restarts and item-wait checks, and dead-lettered messages |
| `rankingBytesRead` | Bytes of Redis data read by `rank` |

Spring publishes these as Micrometer metrics: `rankkit.rank`, tagged `outcome=personalized`, `cold_start` or `storage_unavailable`, plus `rankkit.writes.failed`, `rankkit.kafka.retries`, `rankkit.kafka.dead.letters`, `rankkit.storage.bytes`, `rankkit.queue.depth` and `rankkit.pending`. No user or item IDs ever appear in metric names or tags.

The [`benchmarks`](../benchmarks) folder is a separate project; the README's [measurement section](../README.md#measure-it-locally-m8) has the commands and the numbers.

- [`ScoringBenchmark`][bench-jmh], run by JMH (a Java benchmarking tool), measures only the cosine math: about 0.3 ms for 1,000 items.
- [`Load`][bench-load] measures end-to-end ranking latency, how quickly events become visible, and memory, in memory, Redis and Kafka modes. It fails if an event never becomes visible, a candidate goes missing, a redelivered event changes a profile, or the latency budget is missed.
- [`Quality`][bench-quality] replays a file of time-ordered events, builds profiles from earlier events only, and compares the NDCG@10 of your original order with RankKit's, for both the full model and a smaller INT8 version. The included data is 10 synthetic users, so the result checks the harness rather than proving any real-world benefit.

## 12. Build, tests and CI

### 12.1 The parent POM

[`pom.xml`](../pom.xml) sets rules for every module:

- `maven.compiler.release=17`: the code must compile for Java 17, even on a newer JDK.
- `-Xlint:all -Werror`: every compiler warning fails the build, which keeps the code clean on Java 17, 21 and 25.
- Lombok runs as an annotation processor and is a `provided` dependency: it's needed only while compiling, never by applications that use the JARs.
- The Enforcer plugin requires Java 17+ and Maven 3.9+.
- Every plugin version is pinned, so builds are repeatable.

Each module's POM adds only what it needs:

| Module | Main dependencies |
|---|---|
| `rankkit-core` | None at runtime |
| `rankkit-onnx` | ONNX Runtime 1.23.2, DJL Tokenizers 0.40.0, and LangChain4j's MiniLM JAR (for its model files only) |
| `rankkit-redis` | Lettuce 7.9, the Redis client |
| `rankkit-kafka` | kafka-clients 4.1.2, and Jackson for JSON |
| `rankkit-spring-boot-starter` | Spring Boot 3.5.16 Actuator, plus the three modules above |

### 12.2 Tests

There are 38 tests:

| Module | Test class | What it shows |
|---|---|---|
| core | `RankKitUsageTest` | API basics: the same objects come back, the input isn't modified, bad input is rejected, and a closed instance refuses calls |
| core | `PersonalizationTest` | Profiles, decay, the history window and limit, retries, custom weights and strategies, missing items, and separate apps staying separate |
| core | `BackgroundWritesTest` | Slow inference doesn't block ranking; the queue limit; missing-item timeouts; reporting at shutdown |
| core | `ProfileTest` | The profile math on its own |
| onnx | `MiniLmEmbedderTest` | The real model ranks the mouse above the shoes; its output matches an independent reference within 0.00001; truncation; padding; bad model files |
| redis | `StateCodecTest`, `StorageTest` | The binary format; falling back within the deadline; two instances sharing state; concurrent writes; generations kept apart |
| kafka | `KafkaRankKitTest` | A broker outage; a crash and redelivery counting once; poison messages; rebuild, deletion and rollback |
| starter | `RankKitAutoConfigurationTest` | Local wiring, startup failures for bad settings, reuse of Spring's server settings, and health |

The test helpers in `rankkit-core/src/test/java/com/example/shop` are `TestEmbedder` (hand-made two-number vectors), `TestClock` (time that moves only when a test moves it) and `Product`. They live in a `com.example` package on purpose: from there, they can use only the public API, as a real application would.

### 12.3 CI

[`.github/workflows/ci.yml`](../.github/workflows/ci.yml) runs on every push to `main` and on every pull request:

- `./mvnw verify` on Java 17, 21 and 25 on Linux (x64), and on Java 17 on Linux ARM64, macOS and Windows;
- on Java 17 Linux only, the Redis test in a Testcontainers container, and the plain Java demo;
- with `DJL_OFFLINE=true`, so the tokenizer library never tries to download anything.

The Kafka tests, the Spring Boot example and the benchmarks don't run in CI; they've been run on a laptop.

## 13. One click, traced through every layer

This is distributed mode with Spring Boot, using the controller sketch from 10.5. User 42 saves the keyboard, then searches.

```
 1  browser -> ProductController.save("P101")
 2  rankKit (the Spring bean, a KafkaRankKit).track("req-77", "user-42", "P101", SAVE)
 3  KafkaRankKit: Message.interaction -> JSON -> producer.send(rankkit.shop.interactions, key "shop:user-42")
 4  Kafka stores it on one of 3 partitions, chosen by the key; the receipt completes; the request returns
          ---- a few milliseconds later, on a rankkit-kafka thread ----
 5  interaction consumer: poll() returns the record
 6  KafkaRankKit.process: decode and check it; the user isn't erased and P101 is indexed (quick Redis lookups)
 7  projection.track(...).get()          the projection is a DefaultRankKit
 8     on rankkit-writes: DefaultRankKit -> RedisStore.update("user-42", updated)
 9        GET the user key -> updated(): skip duplicates, merge, expire, sort, trim, Profile.compute
10        Lua compare-and-set -> SET the user key, expiring 90 days after the newest event
11  consumer commitSync(): offset recorded, so lag drops back to 0
          ---- the user opens the search page ----
12  browser -> ProductController.search("user-42", "gaming")
13  products.search(...) -> your matching products, from your database
14  rankKit.rank -> KafkaRankKit.rankDetailed -> projection.rankDetailed
15     on rankkit-redis-read: one MGET for the profile and candidate vectors, within 250 ms
16     Profile.similarity for each, ScoringStrategy, stable sort, refill the scored slots
17  RankResult(PERSONALIZED) -> the controller returns the products, mouse first
```

In local mode, steps 3 to 7 and step 11 disappear: `track` puts the task straight onto `rankkit-writes`, and steps 8 to 10 and 15 use `MemoryStore` instead of Redis.

## 14. Class reference

`public` classes are the API that applications use. Classes without `public` are package-private: only code in the same package can see them, so they can change without breaking applications. `Interaction`, `UserState` and `Profile` are public only because storage adapters in other packages, such as `RedisStore`, have to read and write them.

### `rankkit-core` (package `io.github.linlance07.rankkit`)

| Class | Kind | Role |
|---|---|---|
| [`RankKit`][rk] | Public interface | The API. Contains the `Builder`. |
| [`RankKit.Builder`][builder] | Public class | Collects settings; `build()` wires everything together |
| [`DefaultRankKit`][drk] | Package-private class | The engine: validation, the write queue, profiles, ranking, waiting events, shutdown |
| [`Action`][action] | Public record | An action name, such as `VIEW`, `SAVE`, `PURCHASE` or `Action.of("...")` |
| [`Interaction`][interaction] | Public record | One event: event ID, user, item, action and time |
| [`UserState`][userstate] | Public record | One user's history, evicted event IDs and profile |
| [`Profile`][profile] | Public record | The interest vector and its length; `compute` and `similarity` |
| [`Candidate`][candidate] | Public record | What a scoring strategy sees: item ID, position and similarity |
| [`ScoringStrategy`][scoring] | Public interface | Turns a candidate into a score; `SIMILARITY` is the default |
| [`RankResult`][result] | Public record | The ranked items, the reason, and how many were scored |
| [`RankStats`][stats] | Public record | Counters for monitoring |
| [`Embedder`][embedder] | Public interface | Turns text into a vector |
| [`RankStore`][store] | Public interface | The storage contract, with `Context`, `Factory`, `Snapshot` and `Unavailable` |
| [`MemoryStore`][mem] | Package-private class | Storage in memory |
| [`Settings`][settings] | Package-private record | The validated configuration |
| [`Checks`][checks] | Package-private class | Small input checks |

### `rankkit-onnx` (package `io.github.linlance07.rankkit.onnx`)

| Class or file | Role |
|---|---|
| [`MiniLmEmbedder`][mini] | Runs MiniLM on the CPU: tokenize, infer, pool, normalize |
| [`META-INF/services/io.github.linlance07.rankkit.Embedder`][svc] | Lets `ServiceLoader` find `MiniLmEmbedder` |

### `rankkit-redis` (package `io.github.linlance07.rankkit.redis`)

| Class | Kind | Role |
|---|---|---|
| [`RedisStorage`][redis-storage] | Public record | Connection settings, and the factory that opens a `RedisStore` |
| [`RedisStore`][redis-store] | Package-private class | `RankStore` on Redis: batched reads with a deadline, compare-and-set writes, markers |
| [`StateCodec`][codec] | Package-private record | The binary format and the generation fingerprint |

### `rankkit-kafka` (package `io.github.linlance07.rankkit.kafka`)

| Class | Kind | Role |
|---|---|---|
| [`KafkaRankKit`][krk] | Public class | Publishes writes to Kafka; its consumers apply them to the projection |
| [`KafkaSettings`][kafka-settings] | Public record | Client properties, topic prefix, partitions, replicas, topic creation and `itemWait` |
| [`Recovery`][recovery] | Public class | Rebuilds into a new generation, verifies it, switches, rolls back |
| [`Message`][message] | Package-private record | The JSON message format |
| [`Topics`][topics] | Package-private record | Topic and group names, creating and checking topics, and lag |

### `rankkit-spring-boot-starter` (package `io.github.linlance07.rankkit.spring`)

| Class | Role |
|---|---|
| [`RankKitAutoConfiguration`][autoconf] | Creates the embedder, storage, Kafka settings, `RankKit`, metrics and health beans |
| [`RankKitProperties`][props] | Reads and checks the `rankkit.*` settings |

### Examples and benchmarks

| Class | Role |
|---|---|
| [`LocalPreview`][preview-main] | Plain Java demo: shop, cold start, missing item, articles and NDCG |
| [`Shop`][shop-main] | Spring Boot demo; its `Orders` listener forwards an existing topic |
| [`Load`][bench-load], [`Quality`][bench-quality], [`ScoringBenchmark`][bench-jmh] | Performance, quality and scoring measurements |

## 15. Limits, and what to explore next

Known limits, accepted for a learning project:

- The ranking improvement has only been measured on 10 synthetic users.
- Load testing used one client on one laptop.
- Deletion is logical, and Kafka keeps messages forever.
- In local and Redis modes, queued writes and events waiting for their item live in one process's memory, so a crash loses them. In Kafka mode, they stay in the log and are retried after a restart.
- The demos run without passwords or TLS.
- It isn't published anywhere; the version is `0.1.0-SNAPSHOT`.
- `compose.yaml` hasn't been run end to end.

Ideas for learning more:

1. **Step through it in a debugger.** Run `LocalPreview` from your IDE with breakpoints in `DefaultRankKit.indexItem`, `updated` and `rankDetailed`. Breakpoints inside a write task stop on the `rankkit-writes` thread, not on `main`.
2. **Write a scoring strategy** that blends similarity with something else you know, such as popularity or newness.
3. **Watch Redis:** run `redis-cli --scan --pattern 'rankkit:shop:*'` and `redis-cli monitor` while the shop runs in distributed mode.
4. **Watch Kafka:** read a topic with `bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic rankkit.shop.interactions --from-beginning`.
5. **Try your own data** in the format of `benchmarks/synthetic.psv`, and see how NDCG@10 changes.
6. **Make Kafka faster** by processing records in batches, and measure the difference with `Load`.

[rk]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankKit.java#L31
[builder]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankKit.java#L175
[build]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankKit.java#L315
[drk]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L26
[drk-stats]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L66
[drk-index]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L144
[drk-track]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L167
[drk-rank]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L206
[drk-submit]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L306
[drk-updated]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L413
[drk-unit]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/DefaultRankKit.java#L453
[action]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Action.java#L12
[candidate]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Candidate.java#L10
[checks]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Checks.java#L9
[embedder]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Embedder.java#L10
[interaction]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Interaction.java#L6
[mem]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/MemoryStore.java#L14
[profile]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Profile.java#L15
[profile-compute]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Profile.java#L20
[profile-sim]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Profile.java#L59
[result]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankResult.java#L13
[stats]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankStats.java#L4
[store]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/RankStore.java#L10
[scoring]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/ScoringStrategy.java#L11
[settings]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/Settings.java#L8
[userstate]: ../rankkit-core/src/main/java/io/github/linlance07/rankkit/UserState.java#L11
[test-pers]: ../rankkit-core/src/test/java/com/example/shop/PersonalizationTest.java
[mini]: ../rankkit-onnx/src/main/java/io/github/linlance07/rankkit/onnx/MiniLmEmbedder.java#L22
[mini-tok]: ../rankkit-onnx/src/main/java/io/github/linlance07/rankkit/onnx/MiniLmEmbedder.java#L41
[mini-pool]: ../rankkit-onnx/src/main/java/io/github/linlance07/rankkit/onnx/MiniLmEmbedder.java#L116
[svc]: ../rankkit-onnx/src/main/resources/META-INF/services/io.github.linlance07.rankkit.Embedder
[redis-storage]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/RedisStorage.java#L9
[redis-store]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/RedisStore.java#L38
[redis-cas]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/RedisStore.java#L40
[redis-update]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/RedisStore.java#L198
[codec]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/StateCodec.java#L24
[codec-gen]: ../rankkit-redis/src/main/java/io/github/linlance07/rankkit/redis/StateCodec.java#L27
[krk]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaRankKit.java#L35
[krk-rank]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaRankKit.java#L228
[krk-consume]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaRankKit.java#L232
[krk-process]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaRankKit.java#L270
[krk-lag]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaRankKit.java#L340
[kafka-settings]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/KafkaSettings.java#L7
[message]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/Message.java#L10
[topics]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/Topics.java#L15
[recovery]: ../rankkit-kafka/src/main/java/io/github/linlance07/rankkit/kafka/Recovery.java#L13
[autoconf]: ../rankkit-spring-boot-starter/src/main/java/io/github/linlance07/rankkit/spring/RankKitAutoConfiguration.java#L38
[props]: ../rankkit-spring-boot-starter/src/main/java/io/github/linlance07/rankkit/spring/RankKitProperties.java#L10
[imports]: ../rankkit-spring-boot-starter/src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
[preview-main]: ../examples/src/main/java/com/example/LocalPreview.java#L21
[shop-main]: ../examples/spring-boot/src/main/java/com/example/Shop.java#L21
[shop-orders]: ../examples/spring-boot/src/main/java/com/example/Shop.java#L61
[bench-jmh]: ../benchmarks/src/main/java/io/github/linlance07/rankkit/ScoringBenchmark.java
[bench-load]: ../benchmarks/src/main/java/com/example/Load.java
[bench-quality]: ../benchmarks/src/main/java/com/example/Quality.java
