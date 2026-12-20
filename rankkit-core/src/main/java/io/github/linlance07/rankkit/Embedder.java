package io.github.linlance07.rankkit;

/**
 * Converts item text into a vector of numbers, so that items with similar meanings get similar
 * vectors.
 *
 * <p>RankKit calls the embedder only when indexing items, never while ranking. Implementations
 * must be safe to call from multiple threads.
 */
public interface Embedder extends AutoCloseable {

    /**
     * Returns how many values each vector has. It must not change.
     *
     * @return the number of values, at least 1
     */
    int dimensions();

    /**
     * Converts text into a vector.
     *
     * @param text the item's description
     * @return {@link #dimensions()} finite values, not all zero
     */
    float[] embed(String text);

    /** Releases resources. The caller owns explicitly supplied embedders. */
    @Override
    default void close() {}
}
