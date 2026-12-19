package io.github.linlance07.rankkit;

import io.github.linlance07.rankkit.RankResult.Reason;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class DefaultRankKit implements RankKit {

    /** How far ahead of the clock an event may be, to allow for differences between clocks. */
    private static final Duration FUTURE_TOLERANCE = Duration.ofMinutes(5);

    private final Settings settings;
    private final Map<String, float[]> unitVectors = new ConcurrentHashMap<>();
    private final Map<String, UserState> users = new ConcurrentHashMap<>();
    private final Map<String, List<Interaction>> waitingForItem = new ConcurrentHashMap<>();
    private volatile boolean closed;

    @Override
    public CompletionStage<Void> indexItem(String itemId, String text) {
        Checks.requireNonBlank(itemId, "itemId");
        Checks.requireNonBlank(text, "text");
        ensureOpen();
        float[] unitVector;
        try {
            unitVector = toUnitVector(settings.embedder().embed(text), itemId);
        } catch (RuntimeException e) {
            return CompletableFuture.failedStage(e);
        }
        unitVectors.put(itemId, unitVector);
        applyWaiting(itemId);
        return CompletableFuture.completedStage(null);
    }

    @Override
    public CompletionStage<Void> track(String eventId, String userId, String itemId, Action action) {
        return track(eventId, userId, itemId, action, settings.clock().instant());
    }

    @Override
    public CompletionStage<Void> track(
            String eventId, String userId, String itemId, Action action, Instant occurredAt) {
        Checks.requireNonBlank(eventId, "eventId");
        Checks.requireNonBlank(userId, "userId");
        Checks.requireNonBlank(itemId, "itemId");
        Objects.requireNonNull(action, "action");
        Objects.requireNonNull(occurredAt, "occurredAt");
        ensureOpen();
        if (!settings.weights().containsKey(action)) {
            throw new IllegalArgumentException(
                    "No weight is configured for action '" + action.key() + "'");
        }
        Instant now = settings.clock().instant();
        if (Duration.between(now, occurredAt).compareTo(FUTURE_TOLERANCE) > 0) {
            throw new IllegalArgumentException("occurredAt " + occurredAt
                    + " is more than " + FUTURE_TOLERANCE + " ahead of the clock (" + now + ")");
        }
        if (isOutsideWindow(occurredAt, now)) {
            throw new IllegalArgumentException("occurredAt " + occurredAt
                    + " is older than the history window of " + settings.historyWindow());
        }

        Interaction interaction = new Interaction(eventId, userId, itemId, action, occurredAt);
        if (unitVectors.containsKey(itemId)) {
            apply(interaction);
        } else {
            waitingForItem.compute(itemId, (id, waiting) -> withWaiting(waiting, interaction, now));
            // The item may have been indexed while the interaction was being queued.
            if (unitVectors.containsKey(itemId)) {
                applyWaiting(itemId);
            }
        }
        return CompletableFuture.completedStage(null);
    }

    @Override
    public <T> RankResult<T> rankDetailed(
            String userId, List<T> candidates, Function<? super T, String> itemId) {
        Checks.requireNonBlank(userId, "userId");
        Objects.requireNonNull(candidates, "candidates");
        Objects.requireNonNull(itemId, "itemId");
        ensureOpen();

        List<T> original = new ArrayList<>(candidates);
        String[] ids = new String[original.size()];
        for (int i = 0; i < ids.length; i++) {
            T candidate = original.get(i);
            if (candidate == null) {
                throw new IllegalArgumentException("candidates[" + i + "] is null");
            }
            String id = itemId.apply(candidate);
            if (id == null || id.isBlank()) {
                throw new IllegalArgumentException("ID of candidates[" + i + "] is null or blank");
            }
            ids[i] = id;
        }

        UserState state = currentState(userId);
        if (state == null || !state.profile().usable()) {
            return new RankResult<>(Collections.unmodifiableList(original), Reason.COLD_START, 0);
        }

        List<Scored> scored = new ArrayList<>();
        for (int i = 0; i < ids.length; i++) {
            float[] unitVector = unitVectors.get(ids[i]);
            if (unitVector != null) {
                Candidate candidate = new Candidate(ids[i], i, state.profile().similarity(unitVector));
                double score = settings.scoringStrategy().score(candidate);
                if (!Double.isFinite(score)) {
                    throw new IllegalStateException(
                            "ScoringStrategy returned " + score + " for item '" + ids[i] + "'");
                }
                scored.add(new Scored(i, score));
            }
        }

        // Refill only the scored positions, highest score first. The sort is stable, so equal
        // scores keep the caller's order; comparing with < and > also treats -0.0 and 0.0 as equal.
        List<Scored> byScore = new ArrayList<>(scored);
        byScore.sort((a, b) -> a.score() < b.score() ? 1 : a.score() > b.score() ? -1 : 0);
        List<T> ranked = new ArrayList<>(original);
        for (int k = 0; k < scored.size(); k++) {
            ranked.set(scored.get(k).position(), original.get(byScore.get(k).position()));
        }
        return new RankResult<>(Collections.unmodifiableList(ranked), Reason.PERSONALIZED, scored.size());
    }

    @Override
    public void close() {
        closed = true;
    }

    private void apply(Interaction interaction) {
        users.compute(interaction.userId(), (id, state) -> updated(state, interaction));
    }

    private void applyWaiting(String itemId) {
        List<Interaction> waiting = waitingForItem.remove(itemId);
        if (waiting != null) {
            waiting.forEach(this::apply);
        }
    }

    /** Returns the user's state, first dropping interactions that have left the history window. */
    private UserState currentState(String userId) {
        UserState state = users.get(userId);
        if (state != null && isOutsideWindow(state.oldestActivity(), settings.clock().instant())) {
            state = users.computeIfPresent(userId, (id, current) -> updated(current, null));
        }
        return state;
    }

    /**
     * Returns the user's state with an interaction added, or only refreshed if it is null. Drops
     * interactions outside the history window, keeps the most recent ones up to the limit, and
     * recomputes the profile. Returns null, removing the user, when nothing is left.
     */
    private UserState updated(UserState state, Interaction added) {
        if (state != null && added != null && state.contains(added.eventId())) {
            return state;
        }
        Instant now = settings.clock().instant();
        List<Interaction> history = new ArrayList<>();
        List<Interaction> evicted = new ArrayList<>();
        if (state != null) {
            history.addAll(state.history());
            evicted.addAll(state.evicted());
        }
        if (added != null) {
            history.add(added);
        }
        history.removeIf(i -> isOutsideWindow(i.occurredAt(), now));
        if (history.isEmpty()) {
            return null;
        }
        history.sort(Interaction.CHRONOLOGICAL);
        int excess = Math.max(0, history.size() - settings.historyLimit());
        List<Interaction> retained = List.copyOf(history.subList(excess, history.size()));

        // Remember as many evicted interactions as are kept, so that a retry of one is ignored
        // even when it arrives with a newer time.
        evicted.addAll(history.subList(0, excess));
        evicted.removeIf(i -> isOutsideWindow(i.occurredAt(), now));
        evicted.sort(Interaction.CHRONOLOGICAL);
        List<Interaction> remembered = List.copyOf(
                evicted.subList(Math.max(0, evicted.size() - settings.historyLimit()), evicted.size()));

        Profile profile = Profile.compute(retained, unitVectors::get, settings.weights(),
                settings.halfLife(), now, settings.dimensions());
        return new UserState(retained, remembered, profile);
    }

    /** Adds an interaction to an item's waiting list, skipping retries and dropping expired ones. */
    private List<Interaction> withWaiting(List<Interaction> waiting, Interaction interaction, Instant now) {
        List<Interaction> updated = new ArrayList<>();
        boolean retry = false;
        if (waiting != null) {
            for (Interaction queued : waiting) {
                if (!isOutsideWindow(queued.occurredAt(), now)) {
                    updated.add(queued);
                    retry |= queued.userId().equals(interaction.userId())
                            && queued.eventId().equals(interaction.eventId());
                }
            }
        }
        if (!retry) {
            updated.add(interaction);
        }
        return updated;
    }

    private boolean isOutsideWindow(Instant occurredAt, Instant now) {
        return Duration.between(occurredAt, now).compareTo(settings.historyWindow()) > 0;
    }

    private float[] toUnitVector(float[] vector, String itemId) {
        if (vector == null) {
            throw new IllegalStateException("Embedder returned null for item '" + itemId + "'");
        }
        if (vector.length != settings.dimensions()) {
            throw new IllegalStateException("Embedder returned " + vector.length
                    + " values for item '" + itemId + "', expected " + settings.dimensions());
        }
        double squares = 0;
        for (float value : vector) {
            if (!Float.isFinite(value)) {
                throw new IllegalStateException(
                        "Embedder returned a value that isn't finite for item '" + itemId + "'");
            }
            squares += (double) value * value;
        }
        if (squares == 0) {
            throw new IllegalStateException("Embedder returned all zeros for item '" + itemId + "'");
        }
        double norm = Math.sqrt(squares);
        float[] unitVector = new float[vector.length];
        for (int d = 0; d < vector.length; d++) {
            unitVector[d] = (float) (vector[d] / norm);
        }
        return unitVector;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException(
                    "RankKit for application '" + settings.applicationId() + "' is closed");
        }
    }

    private record Scored(int position, double score) {}
}
