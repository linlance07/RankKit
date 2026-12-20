package com.example;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

public final class LocalPreview {
    private static final Instant NOW = Instant.parse("2026-01-15T12:00:00Z");

    record Product(String sku, String name) {}
    record Article(String slug, String title) {}
    record Event(String id, String user, String sku, Action action, Instant at) {}

    public static void main(String[] args) throws Exception {
        try (RankKit shop = RankKit.builder().applicationId("shop")
                .clock(Clock.fixed(NOW, ZoneOffset.UTC)).build()) {
            shopping(shop);
        }
        try (RankKit news = RankKit.builder().applicationId("news").build()) {
            articles(news);
        }
    }

    private static void shopping(RankKit shop) throws Exception {
        Product shoes = new Product("shoes", "Running Shoes");
        Product mouse = new Product("mouse", "Wireless Gaming Mouse");
        Product missing = new Product("new", "Unindexed arrival");
        List<Product> eligible = List.of(shoes, missing, mouse);
        for (Product product : List.of(shoes, mouse, new Product("keyboard", "Mechanical Gaming Keyboard"),
                new Product("trainers", "Running shoes for marathon training"))) {
            await(shop.indexItem(product.sku(), product.name()));
        }

        Instant yesterday = NOW.minus(1, ChronoUnit.DAYS);
        List<Event> history = List.of(
                new Event("1", "gamer", "keyboard", Action.SAVE, yesterday),
                new Event("2", "runner", "trainers", Action.SAVE, yesterday),
                new Event("3", "gamer", "trainers", Action.VIEW, NOW.minus(7, ChronoUnit.DAYS)),
                new Event("4", "runner", "keyboard", Action.VIEW, NOW.minus(7, ChronoUnit.DAYS)));
        Instant later = NOW.plus(1, ChronoUnit.HOURS);
        List<Event> heldOut = List.of(
                new Event("5", "gamer", "mouse", Action.PURCHASE, later),
                new Event("6", "runner", "shoes", Action.SAVE, later));
        for (Event event : history) {
            if (!event.at().isBefore(NOW)) {
                throw new IllegalArgumentException("History must precede the ranking time");
            }
            await(shop.track(event.id(), event.user(), event.sku(), event.action(), event.at()));
        }

        System.out.println("Shop original: " + names(eligible));
        double baseline = 0;
        double personalized = 0;
        for (Event outcome : heldOut) {
            if (!outcome.at().isAfter(NOW) || eligible.stream().noneMatch(p -> p.sku().equals(outcome.sku()))) {
                throw new IllegalArgumentException("Expected a later interaction with an eligible item");
            }
            RankResult<Product> result = shop.rankDetailed(outcome.user(), eligible, Product::sku);
            System.out.println(outcome.user() + ": " + names(result.items()) + " " + result.reason());
            if (result.scoredCount() != 2 || result.items().get(1) != missing) {
                throw new IllegalStateException("Unindexed product must keep its slot");
            }
            baseline += ndcgAt10(eligible, outcome.sku());
            personalized += ndcgAt10(result.items(), outcome.sku());
        }
        System.out.printf(java.util.Locale.ROOT, "Synthetic NDCG@10: original %.3f, personalized %.3f%n",
                baseline / heldOut.size(), personalized / heldOut.size());
        if (baseline != 1.5 || personalized != 2.0) {
            throw new IllegalStateException("Unexpected ranking for the two synthetic shopping histories");
        }

        RankResult<Product> cold = shop.rankDetailed("new-user", eligible, Product::sku);
        System.out.println("New user: " + names(cold.items()) + " " + cold.reason());
        if (cold.reason() != RankResult.Reason.COLD_START || !cold.items().equals(eligible)) {
            throw new IllegalStateException("A new user must see the original order");
        }
    }

    // One relevant item per impression: ideal DCG is 1. Future labels never enter track().
    private static double ndcgAt10(List<Product> order, String relevantSku) {
        for (int i = 0; i < Math.min(10, order.size()); i++) {
            if (order.get(i).sku().equals(relevantSku)) {
                return Math.log(2) / Math.log(i + 2);
            }
        }
        return 0;
    }

    private static List<String> names(List<Product> products) {
        return products.stream().map(Product::name).toList();
    }

    private static void articles(RankKit news) throws Exception {
        Article saved = new Article("space", "Exploring Mars with a robotic rover");
        List<Article> feed = List.of(new Article("bread", "Baking sourdough bread at home"),
                new Article("mars", "A new rover mission to Mars"));
        for (Article article : feed) {
            await(news.indexItem(article.slug(), article.title()));
        }
        await(news.indexItem(saved.slug(), saved.title()));
        await(news.track("7", "reader", saved.slug(), Action.SAVE));
        List<Article> ranked = news.rank("reader", feed, Article::slug);
        System.out.println("Articles original: " + feed.stream().map(Article::title).toList());
        System.out.println("Reader: " + ranked.stream().map(Article::title).toList());
        if (!ranked.equals(List.of(feed.get(1), feed.get(0)))) {
            throw new IllegalStateException("Expected the Mars article first");
        }
    }

    private static void await(CompletionStage<Void> write) throws Exception {
        write.toCompletableFuture().get(30, TimeUnit.SECONDS);
    }
}
