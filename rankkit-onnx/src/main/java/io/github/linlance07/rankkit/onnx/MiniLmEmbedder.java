package io.github.linlance07.rankkit.onnx;

import ai.djl.huggingface.tokenizers.Encoding;
import ai.djl.huggingface.tokenizers.HuggingFaceTokenizer;
import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OnnxJavaType;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import io.github.linlance07.rankkit.Embedder;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Local CPU inference for the all-MiniLM-L6-v2 token-level ONNX export. */
public final class MiniLmEmbedder implements Embedder {
    private static final int DIMENSIONS = 384;
    private static final OrtEnvironment ENV = OrtEnvironment.getEnvironment();
    private final HuggingFaceTokenizer tokenizer;
    private final OrtSession session;
    private boolean closed;

    /** Loads the model and tokenizer packaged on the classpath. */
    public MiniLmEmbedder() {
        this(null);
    }

    /**
     * Loads a compatible, trusted local export without downloading any files.
     * @param directory directory containing model.onnx and tokenizer.json, or null for bundled assets
     */
    public MiniLmEmbedder(Path directory) {
        try (InputStream json = directory == null ? resource("all-minilm-l6-v2-tokenizer.json")
                : Files.newInputStream(directory.resolve("tokenizer.json"))) {
            tokenizer = HuggingFaceTokenizer.newInstance(json, Map.of(
                    "truncation", "true", "maxLength", "256", "modelMaxLength", "256", "padding", "false"));
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot load MiniLM tokenizer", e);
        }
        boolean ready = false;
        try (OrtSession.SessionOptions options = new OrtSession.SessionOptions()) {
            options.setIntraOpNumThreads(1);
            session = directory == null
                    ? ENV.createSession(bundledModel(), options)
                    : ENV.createSession(directory.resolve("model.onnx").toString(), options);
            try {
                var output = session.getOutputInfo().get("last_hidden_state");
                if (!session.getInputNames().equals(Set.of("input_ids", "attention_mask", "token_type_ids"))
                        || output == null || !(output.getInfo() instanceof TensorInfo tensor)
                        || tensor.type != OnnxJavaType.FLOAT || tensor.getShape().length != 3
                        || tensor.getShape()[2] != DIMENSIONS) {
                    throw new IllegalArgumentException("Expected a MiniLM graph with 384-dimensional token output");
                }
                ready = true;
            } finally {
                if (!ready) {
                    session.close();
                }
            }
        } catch (OrtException e) {
            throw new IllegalStateException("Cannot load MiniLM ONNX model", e);
        } finally {
            if (!ready) {
                tokenizer.close();
            }
        }
    }

    private static InputStream resource(String name) {
        return Objects.requireNonNull(MiniLmEmbedder.class.getResourceAsStream("/" + name),
                "Missing packaged MiniLM resource: " + name);
    }

    private static byte[] bundledModel() {
        try (InputStream stream = resource("all-minilm-l6-v2.onnx")) {
            return stream.readAllBytes();
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read packaged MiniLM model", e);
        }
    }

    @Override
    public int dimensions() {
        return DIMENSIONS;
    }

    @Override
    public synchronized float[] embed(String text) {
        if (closed) {
            throw new IllegalStateException("MiniLM is closed");
        }
        Encoding encoding = tokenizer.encode(text, true, false);
        long[] mask = encoding.getAttentionMask();
        try (OnnxTensor ids = tensor(encoding.getIds());
                OnnxTensor attention = tensor(mask);
                OnnxTensor types = tensor(encoding.getTypeIds());
                OrtSession.Result result = session.run(Map.of(
                        "input_ids", ids, "attention_mask", attention, "token_type_ids", types),
                        Set.of("last_hidden_state"))) {
            return pool(((float[][][]) result.get(0).getValue())[0], mask);
        } catch (OrtException e) {
            throw new IllegalStateException("MiniLM inference failed", e);
        }
    }

    private static OnnxTensor tensor(long[] values) throws OrtException {
        return OnnxTensor.createTensor(ENV, new long[][] {values});
    }

    static float[] pool(float[][] tokens, long[] mask) {
        // L2 normalization cancels the mean's divisor, so only the masked sum is needed.
        float[] vector = new float[DIMENSIONS];
        for (int i = 0; i < mask.length; i++) {
            if (mask[i] != 0) {
                for (int d = 0; d < DIMENSIONS; d++) {
                    vector[d] += tokens[i][d];
                }
            }
        }
        double squares = 0;
        for (float value : vector) {
            squares += (double) value * value;
        }
        if (squares == 0 || !Double.isFinite(squares)) {
            throw new IllegalStateException("Invalid MiniLM embedding");
        }
        double norm = Math.sqrt(squares);
        for (int d = 0; d < DIMENSIONS; d++) {
            vector[d] = (float) (vector[d] / norm);
        }
        return vector;
    }

    @Override
    public synchronized void close() {
        if (!closed) {
            closed = true;
            try {
                session.close();
            } catch (OrtException e) {
                throw new IllegalStateException("Cannot close MiniLM session", e);
            } finally {
                tokenizer.close();
            }
        }
    }
}
