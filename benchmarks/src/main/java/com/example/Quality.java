package com.example;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.RankKit;
import io.github.linlance07.rankkit.RankResult;
import io.github.linlance07.rankkit.onnx.MiniLmEmbedder;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/** Offline evaluation with one impression per user at a common cutoff. */
public final class Quality {
    private record Event(String id, String user, String item, Action action, Instant time) {}
    private record Pair(double original, double ranked) {}
    private final Map<String, String> catalog = new HashMap<>();
    private final Map<String, List<String>> impressions = new HashMap<>();
    private final List<Event> events = new ArrayList<>();
    private final Instant cutoff;

    private Quality(Path file) throws IOException {
        var lines = Files.readAllLines(file);
        cutoff = Instant.parse(lines.get(0));
        Map<String, Set<String>> eventIds = new HashMap<>();
        for (int i = 1; i < lines.size(); i++) {
            String line = lines.get(i);
            if (line.isBlank() || line.startsWith("#")) {
                continue;
            }
            String[] f = line.split("\\|", -1);
            if (Arrays.stream(f).anyMatch(String::isBlank)) {
                throw new IllegalArgumentException("Blank field on line " + (i + 1));
            }
            if (f.length == 3 && f[0].equals("item") && catalog.putIfAbsent(f[1], f[2]) == null) {
                continue;
            }
            if (f.length == 3 && f[0].equals("show")) {
                List<String> ids = List.of(f[2].split(",", -1));
                if (new HashSet<>(ids).size() == ids.size() && impressions.putIfAbsent(f[1], ids) == null) {
                    continue;
                }
            }
            if (f.length == 6 && f[0].equals("event")
                    && eventIds.computeIfAbsent(f[2], ignored -> new HashSet<>()).add(f[1])) {
                events.add(new Event(f[1], f[2], f[3], Action.of(f[4]), Instant.parse(f[5])));
                continue;
            }
            throw new IllegalArgumentException("Malformed or duplicate row at line " + (i + 1));
        }
        if (impressions.isEmpty() || impressions.values().stream().anyMatch(ids -> !catalog.keySet().containsAll(ids))
                || events.stream().anyMatch(e -> !catalog.containsKey(e.item()) || e.time().equals(cutoff))) {
            throw new IllegalArgumentException("Require impressions, known items and events strictly before or after cutoff");
        }
    }

    public static void main(String[] args) throws Exception {
        Quality data = new Quality(Path.of(args.length == 0 ? "benchmarks/synthetic.psv" : args[0]));
        try (MiniLmEmbedder full = new MiniLmEmbedder()) {
            data.evaluate("full", full);
        }
        Path directory = Files.createTempDirectory("rankkit-int8-");
        try {
            copy("/all-minilm-l6-v2-q.onnx", directory.resolve("model.onnx"));
            copy("/all-minilm-l6-v2-q-tokenizer.json", directory.resolve("tokenizer.json"));
            try (MiniLmEmbedder quantized = new MiniLmEmbedder(directory)) {
                data.evaluate("int8", quantized);
            }
        } finally {
            Files.deleteIfExists(directory.resolve("model.onnx"));
            Files.deleteIfExists(directory.resolve("tokenizer.json"));
            Files.delete(directory);
        }
    }

    private static void copy(String resource, Path target) throws IOException {
        try (var stream = Objects.requireNonNull(Quality.class.getResourceAsStream(resource), resource)) {
            Files.copy(stream, target);
        }
    }

    private void evaluate(String model, MiniLmEmbedder embedder) throws Exception {
        try (RankKit kit = RankKit.builder().applicationId("eval").embedder(embedder)
                .clock(Clock.fixed(cutoff, ZoneOffset.UTC)).build()) {
            for (var item : catalog.entrySet()) {
                kit.indexItem(item.getKey(), item.getValue()).toCompletableFuture().get(30, TimeUnit.SECONDS);
            }
            Map<String, Set<String>> labels = new HashMap<>();
            for (Event e : events) {
                if (e.time().isBefore(cutoff)) {
                    if (!e.time().isBefore(kit.historyStart())) {
                        kit.track(e.id(), e.user(), e.item(), e.action(), e.time())
                                .toCompletableFuture().get(30, TimeUnit.SECONDS);
                    }
                } else if (e.action().equals(Action.SAVE) || e.action().equals(Action.PURCHASE)) {
                    labels.computeIfAbsent(e.user(), ignored -> new HashSet<>()).add(e.item());
                }
            }
            List<Pair> warm = new ArrayList<>();
            List<Pair> cold = new ArrayList<>();
            int scored = 0;
            int shown = 0;
            for (var row : impressions.entrySet()) {
                List<String> original = row.getValue();
                Set<String> relevant = new HashSet<>(labels.getOrDefault(row.getKey(), Set.of()));
                relevant.retainAll(original);
                if (relevant.isEmpty()) {
                    continue;
                }
                var result = kit.rankDetailed(row.getKey(), original, id -> id);
                boolean isCold = result.reason() == RankResult.Reason.COLD_START;
                if (result.reason() == RankResult.Reason.STORAGE_UNAVAILABLE
                        || result.items().size() != original.size() || !result.items().containsAll(original)
                        || (isCold && !original.equals(result.items()))) {
                    throw new IllegalStateException("Ranking invariant failed");
                }
                scored += result.scoredCount();
                shown += original.size();
                (isCold ? cold : warm).add(new Pair(ndcg(original, relevant), ndcg(result.items(), relevant)));
            }
            if (shown == 0) {
                throw new IllegalArgumentException("No later eligible save or purchase to evaluate");
            }
            System.out.printf(Locale.ROOT, "%s eligible impressions=%d/%d scored slots=%d/%d%n",
                    model, warm.size() + cold.size(), impressions.size(), scored, shown);
            report("warm", warm);
            report("cold", cold);
        }
    }

    private static double ndcg(List<String> items, Set<String> relevant) {
        double gain = 0;
        double ideal = 0;
        for (int i = 0; i < Math.min(10, items.size()); i++) {
            double discount = Math.log(2) / Math.log(i + 2);
            if (relevant.contains(items.get(i))) {
                gain += discount;
            }
            if (i < relevant.size()) {
                ideal += discount;
            }
        }
        return gain / ideal;
    }

    private static void report(String group, List<Pair> pairs) {
        if (pairs.isEmpty()) {
            System.out.println(group + " n=0");
            return;
        }
        Random random = new Random(42);
        double[] differences = new double[2000];
        for (int i = 0; i < differences.length; i++) {
            for (int j = 0; j < pairs.size(); j++) {
                Pair sample = pairs.get(random.nextInt(pairs.size()));
                differences[i] += (sample.ranked() - sample.original()) / pairs.size();
            }
        }
        Arrays.sort(differences);
        System.out.printf(Locale.ROOT, "%s n=%d NDCG@10 %.4f -> %.4f paired 95%% bootstrap delta [%.4f, %.4f]%n",
                group, pairs.size(), pairs.stream().mapToDouble(Pair::original).average().orElseThrow(),
                pairs.stream().mapToDouble(Pair::ranked).average().orElseThrow(), differences[50], differences[1949]);
    }
}
