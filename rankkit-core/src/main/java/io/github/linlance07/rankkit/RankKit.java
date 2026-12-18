package io.github.linlance07.rankkit;

import java.util.List;
import java.util.function.Function;

/**
 * Reorders lists an application already has, based on what each user has interacted with.
 *
 * <p>Create one instance per application with {@link #builder()}, share it across threads for
 * the lifetime of the application, and close it when the application stops.
 */
public interface RankKit extends AutoCloseable {

    /** Returns a builder for a new instance. */
    static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the candidates in personalized order for a user.
     *
     * <p>The result is a new unmodifiable list containing exactly the given candidates, including
     * duplicates. The input list is never modified. A user with no profile gets the original
     * order.
     *
     * @param userId the user to personalize for
     * @param candidates the items eligible to show, in the application's own order
     * @param itemId returns the ID that identifies each candidate
     * @param <T> the application's own item type
     * @return the same candidates, in personalized order
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if {@code userId} is blank, a candidate is null, or a
     *     candidate's ID is null or blank
     * @throws IllegalStateException if this instance is closed
     */
    <T> List<T> rank(String userId, List<T> candidates, Function<? super T, String> itemId);

    /** Stops this instance. Later calls to {@link #rank} fail; closing again has no effect. */
    @Override
    void close();

    /** Configures and creates a {@link RankKit} instance. */
    final class Builder {

        private String applicationId;

        private Builder() {}

        /**
         * Sets the ID that keeps this application's data separate from other applications'.
         * Required.
         *
         * @param applicationId a non-blank ID, such as {@code "shop"}
         * @return this builder
         */
        public Builder applicationId(String applicationId) {
            this.applicationId = applicationId;
            return this;
        }

        /**
         * Creates the instance.
         *
         * @return a new instance
         * @throws NullPointerException if no application ID was set
         * @throws IllegalArgumentException if the application ID is blank
         */
        public RankKit build() {
            return new DefaultRankKit(applicationId);
        }
    }
}
