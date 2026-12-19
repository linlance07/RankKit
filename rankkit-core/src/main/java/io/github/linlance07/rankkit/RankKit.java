package io.github.linlance07.rankkit;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/**
 * Reorders lists an application already has, based on what each user has interacted with.
 *
 * <p>Index each item's text with {@link #indexItem}, record what users do with {@link #track}, and
 * pass the list the application is about to show to {@link #rank}. Create one instance per
 * application with {@link #builder()}, share it across threads for the lifetime of the
 * application, and close it when the application stops.
 */
public interface RankKit extends AutoCloseable {

    /**
     * Returns a builder for a new instance.
     *
     * @return a new builder
     */
    static Builder builder() {
        return new Builder();
    }

    /**
     * Adds or replaces an item, using the configured {@link Embedder} to convert its text into a
     * vector. Interactions already tracked for the item start counting once it is indexed.
     * Replacing an item's text changes each existing profile from that user's next interaction.
     *
     * @param itemId the ID the application uses for the item
     * @param text a description of the item, such as its name and summary
     * @return a stage that completes when the item is indexed, or completes exceptionally if the
     *     embedder fails or returns an invalid vector
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if an argument is blank
     * @throws IllegalStateException if this instance is closed
     */
    CompletionStage<Void> indexItem(String itemId, String text);

    /**
     * Records that a user interacted with an item just now. See
     * {@link #track(String, String, String, Action, Instant)}.
     *
     * @param eventId an ID unique among this user's events, so that retries are ignored
     * @param userId the user who interacted
     * @param itemId the item the user interacted with
     * @param action what the user did; it must have a weight
     * @return a stage that completes when the interaction is recorded
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if an ID is blank or the action has no weight
     * @throws IllegalStateException if this instance is closed
     */
    CompletionStage<Void> track(String eventId, String userId, String itemId, Action action);

    /**
     * Records that a user interacted with an item at a given time, for example when forwarding
     * events the application already publishes or importing recent history.
     *
     * <p>Repeating an event ID the user already has has no effect, so retries are safe. RankKit
     * remembers each user's most recent event IDs within the history window, up to twice the
     * history limit. Interactions count by when they happened, not when they arrive, and lose half
     * their influence every half-life. An interaction with an item that isn't indexed yet starts
     * counting once the item is indexed.
     *
     * @param eventId an ID unique among this user's events, so that retries are ignored
     * @param userId the user who interacted
     * @param itemId the item the user interacted with
     * @param action what the user did; it must have a weight
     * @param occurredAt when the user did it
     * @return a stage that completes when the interaction is recorded
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if an ID is blank, the action has no weight, or
     *     {@code occurredAt} is older than the history window or more than five minutes ahead of
     *     the clock
     * @throws IllegalStateException if this instance is closed
     */
    CompletionStage<Void> track(
            String eventId, String userId, String itemId, Action action, Instant occurredAt);

    /**
     * Returns the candidates in personalized order for a user.
     *
     * <p>The result is a new unmodifiable list containing exactly the given candidates, including
     * duplicates. The input list is never modified. See {@link #rankDetailed} for how candidates
     * are ordered.
     *
     * @param userId the user to personalize for
     * @param candidates the items eligible to show, in the application's own order
     * @param itemId returns the ID of each candidate's item
     * @param <T> the application's own item type
     * @return the same candidates, in personalized order
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if {@code userId} is blank, a candidate is null, or a
     *     candidate's ID is null or blank
     * @throws IllegalStateException if this instance is closed, or the scoring strategy returns a
     *     score that isn't finite
     */
    default <T> List<T> rank(String userId, List<T> candidates, Function<? super T, String> itemId) {
        return rankDetailed(userId, candidates, itemId).items();
    }

    /**
     * Same as {@link #rank}, but also reports why the list has its order.
     *
     * <p>Only candidates whose items are indexed are scored, using the configured
     * {@link ScoringStrategy}. Every other candidate keeps its position, and candidates with equal
     * scores keep their original order. A user with no usable profile gets the original order,
     * reported as {@link RankResult.Reason#COLD_START}.
     *
     * @param userId the user to personalize for
     * @param candidates the items eligible to show, in the application's own order
     * @param itemId returns the ID of each candidate's item
     * @param <T> the application's own item type
     * @return the same candidates in personalized order, with the reason and number scored
     * @throws NullPointerException if an argument is null
     * @throws IllegalArgumentException if {@code userId} is blank, a candidate is null, or a
     *     candidate's ID is null or blank
     * @throws IllegalStateException if this instance is closed, or the scoring strategy returns a
     *     score that isn't finite
     */
    <T> RankResult<T> rankDetailed(
            String userId, List<T> candidates, Function<? super T, String> itemId);

    /** Stops this instance. Later calls fail; closing again has no effect. */
    @Override
    void close();

    /** Configures and creates a {@link RankKit} instance. */
    final class Builder {

        private String applicationId;
        private Embedder embedder;
        private final Map<Action, Double> weights =
                new HashMap<>(Map.of(Action.VIEW, 1.0, Action.SAVE, 3.0, Action.PURCHASE, 5.0));
        private Duration halfLife = Duration.ofDays(14);
        private Duration historyWindow = Duration.ofDays(90);
        private int historyLimit = 100;
        private ScoringStrategy scoringStrategy = ScoringStrategy.SIMILARITY;
        private Clock clock = Clock.systemUTC();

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
         * Sets how item text becomes vectors. Required.
         *
         * @param embedder the embedder to use
         * @return this builder
         */
        public Builder embedder(Embedder embedder) {
            this.embedder = Objects.requireNonNull(embedder, "embedder");
            return this;
        }

        /**
         * Sets how strongly an action signals interest, replacing its default or adding a new
         * action. The defaults are view 1, save 3 and purchase 5.
         *
         * @param action the action
         * @param weight a positive, finite weight
         * @return this builder
         * @throws IllegalArgumentException if {@code weight} isn't positive and finite
         */
        public Builder weight(Action action, double weight) {
            Objects.requireNonNull(action, "action");
            if (!(weight > 0) || Double.isInfinite(weight)) {
                throw new IllegalArgumentException("weight for '" + action.key()
                        + "' must be positive and finite, but was " + weight);
            }
            weights.put(action, weight);
            return this;
        }

        /**
         * Sets how long an interaction takes to lose half its influence. The default is 14 days.
         *
         * @param halfLife a positive duration
         * @return this builder
         */
        public Builder halfLife(Duration halfLife) {
            this.halfLife = Checks.requirePositive(halfLife, "halfLife");
            return this;
        }

        /**
         * Sets how far back interactions count. Older interactions stop counting, and a user with
         * none left gets the original order. The default is 90 days.
         *
         * @param historyWindow a positive duration
         * @return this builder
         */
        public Builder historyWindow(Duration historyWindow) {
            this.historyWindow = Checks.requirePositive(historyWindow, "historyWindow");
            return this;
        }

        /**
         * Sets how many of each user's most recent interactions count. RankKit also remembers the
         * IDs of as many older interactions, so that retries of them are ignored. The default is
         * 100.
         *
         * @param historyLimit at least 1
         * @return this builder
         */
        public Builder historyLimit(int historyLimit) {
            if (historyLimit < 1) {
                throw new IllegalArgumentException(
                        "historyLimit must be at least 1, but was " + historyLimit);
            }
            this.historyLimit = historyLimit;
            return this;
        }

        /**
         * Replaces how candidates are scored. The default is {@link ScoringStrategy#SIMILARITY}.
         *
         * @param scoringStrategy the strategy to use
         * @return this builder
         */
        public Builder scoringStrategy(ScoringStrategy scoringStrategy) {
            this.scoringStrategy = Objects.requireNonNull(scoringStrategy, "scoringStrategy");
            return this;
        }

        /**
         * Sets the clock for the current time. The default is the system clock.
         *
         * @param clock the clock to use
         * @return this builder
         */
        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /**
         * Creates the instance.
         *
         * @return a new instance
         * @throws NullPointerException if the application ID or embedder isn't set
         * @throws IllegalArgumentException if the application ID is blank, or the embedder has
         *     fewer than 1 dimension
         */
        public RankKit build() {
            Checks.requireNonBlank(applicationId, "applicationId");
            Objects.requireNonNull(embedder, "embedder");
            int dimensions = embedder.dimensions();
            if (dimensions < 1) {
                throw new IllegalArgumentException(
                        "embedder must have at least 1 dimension, but has " + dimensions);
            }
            return new DefaultRankKit(new Settings(applicationId, embedder, dimensions,
                    Map.copyOf(weights), halfLife, historyWindow, historyLimit, scoringStrategy, clock));
        }
    }
}
