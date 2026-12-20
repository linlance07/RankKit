package io.github.linlance07.rankkit.onnx;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.linlance07.rankkit.Action;
import io.github.linlance07.rankkit.Embedder;
import io.github.linlance07.rankkit.RankKit;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MiniLmEmbedderTest {
    private static final String KEYBOARD = "Mechanical Gaming Keyboard";

    @Test
    void discoversBundledModelAndPersonalizesWithoutCustomVectors() {
        try (RankKit kit = RankKit.builder().applicationId("shop").build()) {
            await(kit.indexItem("keyboard", KEYBOARD));
            await(kit.indexItem("mouse", "Wireless Gaming Mouse"));
            await(kit.indexItem("shoes", "Running Shoes"));
            await(kit.track("saved", "user", "keyboard", Action.SAVE));
            assertEquals(List.of("mouse", "shoes"),
                    kit.rank("user", List.of("shoes", "mouse"), id -> id));
        }
    }

    @Test
    void explicitModelWinsAndOnlyRunsForIndexing() {
        class CountingModel implements Embedder {
            private int calls;

            @Override
            public int dimensions() {
                return 2;
            }

            @Override
            public float[] embed(String text) {
                calls++;
                return text.equals("a") ? new float[] {1, 0} : new float[] {0, 1};
            }
        }
        CountingModel model = new CountingModel();
        try (RankKit kit = RankKit.builder().applicationId("shop").embedder(model).build()) {
            await(kit.indexItem("1", "a"));
            await(kit.indexItem("2", "b"));
            for (int i = 0; i < 3; i++) {
                await(kit.track("e" + i, "u", "2", Action.VIEW));
                assertEquals(List.of("2", "1"), kit.rank("u", List.of("1", "2"), id -> id));
            }
            assertEquals(2, model.calls);
        }
    }

    @Test
    void matchesPaddedReferenceAndTruncatesAt256IncludingSpecialTokens() throws IOException {
        // Python tokenizers 0.22.2, ONNX Runtime 1.32.0, padded to 256, masked mean + L2.
        float[] reference = new float[384];
        try (var stream = getClass().getResourceAsStream("/keyboard.txt")) {
            String[] values = new String(stream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
                    .strip().split("\\s+");
            assertEquals(reference.length, values.length);
            for (int i = 0; i < values.length; i++) {
                reference[i] = Float.parseFloat(values[i]);
            }
        }
        MiniLmEmbedder model = new MiniLmEmbedder();
        try (model) {
            assertArrayEquals(reference, model.embed(KEYBOARD), 1e-5f);
            String prefix = "car ".repeat(254);
            assertArrayEquals(model.embed(prefix), model.embed(prefix + "shoes"), 1e-5f);
            assertFalse(Arrays.equals(model.embed(prefix), model.embed("car ".repeat(200) + "shoes")));
        }
        assertThrows(IllegalStateException.class, () -> model.embed(KEYBOARD));
    }

    @Test
    void ignoresPaddingWhenPooling() {
        float[][] tokens = new float[3][384];
        tokens[0][0] = 3;
        tokens[1][1] = 4;
        tokens[2][0] = 100;
        float[] pooled = MiniLmEmbedder.pool(tokens, new long[] {1, 1, 0});
        assertEquals(0.6f, pooled[0], 1e-6f);
        assertEquals(0.8f, pooled[1], 1e-6f);
    }

    @Test
    void rejectsInvalidLocalExportInsteadOfUsingBundledModel(@TempDir Path directory) throws IOException {
        try (var json = getClass().getResourceAsStream("/all-minilm-l6-v2-tokenizer.json")) {
            Files.copy(json, directory.resolve("tokenizer.json"));
        }
        Files.writeString(directory.resolve("model.onnx"), "not an ONNX model");
        assertThrows(IllegalStateException.class, () -> new MiniLmEmbedder(directory));
    }

    private static void await(CompletionStage<Void> stage) {
        stage.toCompletableFuture().orTimeout(30, TimeUnit.SECONDS).join();
    }
}
