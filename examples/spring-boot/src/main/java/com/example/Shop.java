package com.example;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.kafka.KafkaRankKit;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@SpringBootApplication
public class Shop {
    record Product(String sku, String description) {}

    public static void main(String[] args) throws Exception {
        try (var context = SpringApplication.run(Shop.class, args)) {
            RankKit kit = context.getBean(RankKit.class);
            if (kit instanceof KafkaRankKit distributed) {
                await(distributed.ready());
            }
            Product shoes = new Product("shoes", "Running shoes");
            Product mouse = new Product("mouse", "Wireless gaming mouse");
            List<Product> results = List.of(shoes, mouse);
            for (Product product : results) {
                await(kit.indexItem(product.sku(), product.description()));
            }
            await(kit.indexItem("keyboard", "Mechanical gaming keyboard"));
            await(kit.track("saved-keyboard", "demo", "keyboard", Action.SAVE));
            if (kit instanceof KafkaRankKit distributed) {
                long start = System.nanoTime();
                while (distributed.lag() != 0) {
                    if (System.nanoTime() - start > TimeUnit.SECONDS.toNanos(30)) {
                        throw new IllegalStateException("Kafka projection has not caught up");
                    }
                    Thread.sleep(100);
                }
            }
            var ranked = kit.rank("demo", results, Product::sku);
            System.out.println("Personalized: " + ranked);
            if (!ranked.equals(List.of(mouse, shoes))) {
                throw new IllegalStateException("Expected the mouse first");
            }
            if (context.getEnvironment().containsProperty("shop.orders-topic")) {
                new CountDownLatch(1).await();
            }
        }
    }

    private static void await(CompletionStage<Void> operation) throws Exception {
        operation.toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    @Component
    @ConditionalOnProperty(name = "shop.orders-topic")
    static class Orders {
        private final RankKit kit;

        Orders(RankKit kit) { this.kit = kit; }

        @KafkaListener(topics = "${shop.orders-topic}", groupId = "rankkit-shop-orders")
        void forward(String line) throws Exception {
            String[] fields = line.split(",", -1);
            if (fields.length != 4) {
                throw new IllegalArgumentException("Expected event,user,sku,ISO-8601-time");
            }
            await(kit.track(fields[0], fields[1], fields[2], Action.PURCHASE, Instant.parse(fields[3])));
        }
    }
}
