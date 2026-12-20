package io.github.linlance07.rankkit;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.NoArgsConstructor;
import lombok.NonNull;
import lombok.Setter;
import lombok.experimental.Accessors;

/**
 * Reorders lists an application already has, based on what each user has interacted with.
 *
 * <p>Index each item's text with {@link #indexItem}, record what users do with {@link #track}, and
 * pass the list the application is about to show to {@link #rank}. Create one instance per
 * application with {@link #builder()}, share it across threads for the lifetime of the
 * application, and close it when the application stops.
 *
 * <p>Local writes run in submission order on a bounded worker. Observe the returned stages:
 * overload fails them with {@link java.util.concurrent.RejectedExecutionException}. Ranking
 * reads available state without waiting. Never block a completion callback on another write.
 */
public interface RankKit extends AutoCloseable {

    /** Application namespace for storage and messaging adapters. */
    String applicationId();

    /** Non-blocking, local operational counters. */
    RankStats stats();

    /** Check readiness outside ranking, for example before committing a broker offset. */
    boolean isIndexed(String itemId);

    /** Permanently retire an item and its revisions in this generation. */
    CompletionStage<Void> removeItem(String itemId);

    /** Erase the profile and retire its opaque user ID in this generation. */
    CompletionStage<Void> eraseUser(String userId);

    boolean isRemoved(String itemId);
    boolean isErased(String userId);
    boolean isEmpty();
    Instant historyStart();

    /** Diagnostic cosine scores for replay validation, not a ranking fallback. */
    Map<String, Double> similarities(String userId, List<String> items);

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
     *     queue is full, the embedder fails or it returns an invalid vector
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
     * @return a stage that completes when the interaction is applied or queued for a missing item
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
     * counting if indexed before the missing-item deadline. Otherwise the configured
     * missing-item handler is notified.
     *
     * @param eventId an ID unique among this user's events, so that retries are ignored
     * @param userId the user who interacted
     * @param itemId the item the user interacted with
     * @param action what the user did; it must have a weight
     * @param occurredAt when the user did it
     * @return a stage that completes when the interaction is applied or queued for a missing item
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

    /**
     * Drains accepted writes, reports unresolved events and closes the default model.
     * @throws IllegalStateException if called on a RankKit worker thread
     */
    @Override
    void close();

    /** Configures and creates a {@link RankKit} instance. */
    @NoArgsConstructor(access = AccessLevel.PRIVATE)
    @Accessors(fluent = true)
    final class Builder {

        /**
         * Sets the ID that keeps this application's data separate from other applications'.
         * Required.
         *
         * @param applicationId a non-blank ID, such as {@code "shop"}
         */
        @Setter
        private String applicationId;

        /** Selects the storage provider. Defaults to isolated in-memory storage. */
        @Setter
        @NonNull
        private RankStore.Factory storage = MemoryStore::new;

        /**
         * Overrides the service-loaded model. The caller owns and closes this embedder.
         *
         * @param embedder the embedder to use
         */
        @Setter
        @NonNull
        private Embedder embedder;

        /**
         * Replaces how candidates are scored. The default is {@link ScoringStrategy#SIMILARITY}.
         *
         * @param scoringStrategy the strategy to use
         */
        @Setter
        @NonNull
        private ScoringStrategy scoringStrategy = ScoringStrategy.SIMILARITY;

        /**
         * Sets the clock for the current time. The default is the system clock.
         *
         * @param clock the clock to use
         */
        @Setter
        @NonNull
        private Clock clock = Clock.systemUTC();

        private long missingItemTimeoutNanos = Duration.ofMinutes(1).toNanos();

        /**
         * Called with the user and event IDs when a pending event expires or is abandoned at shutdown.
         * The default logs a warning without identifiers. Callbacks should not block.
         *
         * @param onMissingItem failure handler
         */
        @Setter
        @NonNull
        private BiConsumer<String, String> onMissingItem = (user, event) ->
                System.getLogger(RankKit.class.getName()).log(System.Logger.Level.WARNING,
                        "Interaction discarded because its item was not indexed in time");

        /**
         * Sets how long to wait for an unindexed item, in elapsed time. Defaults to one minute.
         *
         * @param timeout positive duration
         * @return this builder
         */
        public Builder missingItemTimeout(Duration timeout) {
            missingItemTimeoutNanos = Checks.requirePositive(timeout, "missingItemTimeout").toNanos();
            return this;
        }

        private final Map<Action, Double> weights =
                new HashMap<>(Map.of(Action.VIEW, 1.0, Action.SAVE, 3.0, Action.PURCHASE, 5.0));
        private Duration halfLife = Duration.ofDays(14);
        private Duration historyWindow = Duration.ofDays(90);
        private int historyLimit = 100;

        /**
         * Sets how strongly an action signals interest, replacing its default or adding a new
         * action. The defaults are view 1, save 3 and purchase 5.
         *
         * @param action the action
         * @param weight a positive, finite weight
         * @return this builder
         * @throws IllegalArgumentException if {@code weight} isn't positive and finite
         */
        public Builder weight(@NonNull Action action, double weight) {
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
         * Creates the instance.
         *
         * @return a new instance
         * @throws NullPointerException if the application ID or embedder isn't set
         * @throws IllegalArgumentException if the application ID is blank, or the embedder has
         *     fewer than 1 dimension
         */
        public RankKit build() {
            Checks.requireNonBlank(applicationId, "applicationId");
            Embedder model = embedder != null ? embedder : ServiceLoader.load(Embedder.class)
                    .findFirst().orElseThrow(() -> new NullPointerException(
                            "Supply an embedder or add rankkit-onnx"));
            int dimensions = model.dimensions();
            if (dimensions < 1) {
                if (embedder == null) {
                    model.close();
                }
                throw new IllegalArgumentException(
                        "embedder must have at least 1 dimension, but has " + dimensions);
            }
            Settings settings = new Settings(applicationId, model, dimensions,
                    Map.copyOf(weights), halfLife, historyWindow, historyLimit, scoringStrategy, clock,
                    embedder == null, missingItemTimeoutNanos, onMissingItem);
            try {
                return new DefaultRankKit(settings, storage.open(new RankStore.Context(applicationId,
                        dimensions, settings.weights(), halfLife, historyWindow, historyLimit, clock)));
            } catch (RuntimeException failure) {
                if (settings.ownsEmbedder()) {
                    model.close();
                }
                throw failure;
            }
        }
    }
}
