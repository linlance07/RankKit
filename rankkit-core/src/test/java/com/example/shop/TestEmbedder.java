package com.example.shop;

import io.github.linlance07.rankkit.Embedder;
import java.util.Map;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

/** Returns hand-made vectors for known texts, standing in for a real AI model. */
@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class TestEmbedder implements Embedder {

    private final Map<String, float[]> vectors;

    /** Gaming gear points one way and shoes another, so the two interests compete. */
    static TestEmbedder shop() {
        return new TestEmbedder(Map.of(
                "Mechanical Gaming Keyboard", new float[] {1, 0},
                "Wireless Gaming Mouse", new float[] {1, 0},
                "Running Shoes", new float[] {0, 1}));
    }

    @Override
    public int dimensions() {
        return 2;
    }

    @Override
    public float[] embed(String text) {
        float[] vector = vectors.get(text);
        if (vector == null) {
            throw new IllegalArgumentException("No test vector for '" + text + "'");
        }
        return vector.clone();
    }
}
