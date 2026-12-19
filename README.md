# RankKit

Personalized ordering for the lists your Java application already has.

Your application tells RankKit about its items and what users do with them. When it shows a list, such as search results or a category page, RankKit returns the same items reordered for that user. Your application still decides which items are eligible to show, so search, filtering, stock and permissions stay with it.

> [!NOTE]
> **Early development.** Personalized ordering works, but you must supply the `Embedder` that turns item text into vectors. The built-in AI model, background processing, and Redis and Kafka support are not available yet. All data is kept in memory and lost when the application stops.

## Requirements

- Java 17 or newer (developed with Azul Zulu 17)

## Build

```sh
./mvnw verify
```

The Maven Wrapper downloads and verifies the pinned Maven version the first time it runs.

Maven runs [Lombok](https://projectlombok.org/) during compilation. Applications using RankKit don't need Lombok. When editing RankKit, enable annotation processing in your IDE. To include generated builder methods in Javadoc, run [delombok](https://projectlombok.org/features/delombok) on the module's source directory first.

## Usage preview

```java
// Create once when the application starts, and share it.
RankKit rankKit = RankKit.builder()
        .applicationId("shop")
        .embedder(embedder)   // turns item text into vectors; a built-in AI model is planned
        .build();

// Tell RankKit about your items and what users do with them.
rankKit.indexItem("P101", "Mechanical Gaming Keyboard");
rankKit.indexItem("P102", "Wireless Gaming Mouse");
rankKit.indexItem("P103", "Running Shoes");
rankKit.track("event-1", "user-42", "P101", Action.SAVE);

// Pass the list your application already built, plus how to get each item's ID.
// With an embedder that captures meaning, the mouse now ranks above the shoes for user-42.
List<Product> ordered = rankKit.rank("user-42", products, Product::getId);

// When the application stops.
rankKit.close();
```

`rank` returns a new list with exactly the same objects and never modifies the list you pass in. `rankDetailed` also reports whether the order was personalized and how many items were scored.

## How ranking works

- Each item's text becomes a vector, so items with similar meanings point in similar directions.
- A user's profile adds up the vectors of the items they interacted with. A view counts 1, a save 3 and a purchase 5. Change these or add your own actions with `weight(...)`.
- Older interactions count less: each loses half its influence every 14 days (`halfLife`). Only each user's 100 most recent interactions (`historyLimit`) from the last 90 days (`historyWindow`) count.
- Items are ordered by how closely they match the profile. Items that aren't indexed keep their positions, and items with equal scores keep your order. To change the scoring, supply a `ScoringStrategy`.
- Users with no recent activity get your original order, reported as `COLD_START`.
- Tracking an event ID again has no effect, so retries are safe. RankKit remembers each user's 200 most recent event IDs from the history window. Interactions count by when they happened, not when they arrive.

## License

[MIT](LICENSE)
