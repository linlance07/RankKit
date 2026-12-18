# RankKit

Personalized ordering for the lists your Java application already has.

Your application tells RankKit about its items and what users do with them. When it shows a list, such as search results or a category page, RankKit returns the same items reordered for that user. Your application still decides which items are eligible to show, so search, filtering, stock and permissions stay with it.

> [!NOTE]
> **Early development.** Only the API skeleton exists. `rank` validates its input and returns the original order for every user. Tracking interactions, AI embeddings and personalized ordering are not available yet.

## Requirements

- Java 17 or newer (developed with Azul Zulu 17)

## Build

```sh
./mvnw verify
```

The Maven Wrapper downloads and verifies the pinned Maven version the first time it runs.

## Usage preview

```java
// Create once when the application starts, and share it.
RankKit rankKit = RankKit.builder()
        .applicationId("shop")
        .build();

// Pass the list your application already built, plus how to get each item's ID.
List<Product> ordered = rankKit.rank("user-42", products, Product::getId);

// When the application stops.
rankKit.close();
```

`rank` returns a new list with exactly the same objects and never modifies the list you pass in.

## License

[MIT](LICENSE)
