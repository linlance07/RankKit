package io.github.linlance07.rankkit;

import io.github.linlance07.rankkit.RankResult.Reason;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import lombok.AccessLevel;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor(access = AccessLevel.PACKAGE)
final class DefaultRankKit implements RankKit {

    /** How far ahead of the clock an event may be, to allow for differences between clocks. */
    private static final Duration FUTURE_TOLERANCE = Duration.ofMinutes(5);
    private static final int CAPACITY = 1024;

    private final Settings settings;
    private final RankStore store;
    private final LongAdder personalized = new LongAdder();
    private final LongAdder coldStarts = new LongAdder();
    private final LongAdder fallbacks = new LongAdder();
    private final LongAdder failedWrites = new LongAdder();
    private final Map<EventKey, Pending> waiting = new ConcurrentHashMap<>();
    private boolean checkingRemoteItems;
    private volatile Thread timer;
    private volatile Thread writer;
    private final ScheduledThreadPoolExecutor deadlines = newDeadlineScheduler();
    private final ThreadPoolExecutor writes = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(CAPACITY), task -> {
                writer = daemon(task, "rankkit-writes");
                return writer;
            });

    private ScheduledThreadPoolExecutor newDeadlineScheduler() {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, task -> {
            timer = daemon(task, "rankkit-deadlines");
            return timer;
        });
        scheduler.setRemoveOnCancelPolicy(true);
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        return scheduler;
    }

    private static Thread daemon(Runnable task, String name) {
        Thread thread = new Thread(task, name);
        thread.setDaemon(true);
        return thread;
    }

    @Override
    public RankStats stats() {
        return new RankStats(personalized.sum(), coldStarts.sum(), fallbacks.sum(), failedWrites.sum(),
                writes.getQueue().size(), waiting.size(), 0, 0, store.rankingBytesRead());
    }

    @Override
    public String applicationId() {
        return settings.applicationId();
    }

    @Override
    public boolean isIndexed(String itemId) {
        ensureOpen();
        Checks.requireNonBlank(itemId, "itemId");
        return store.items(List.of(itemId)).containsKey(itemId);
    }

    @Override public boolean isEmpty() { ensureOpen(); return store.isEmpty(); }
    @Override public boolean isErased(String user) { ensureOpen(); return store.erased(user); }
    @Override public boolean isRemoved(String item) { ensureOpen(); return store.removed(item); }
    @Override public Instant historyStart() { return settings.clock().instant().minus(settings.historyWindow()); }

    @Override
    public Map<String, Double> similarities(String user, List<String> items) {
        ensureOpen();
        var snapshot = store.read(user, items, state -> updated(state, null));
        if (snapshot.profile() == null || !snapshot.profile().usable()) {
            return Map.of();
        }
        Map<String, Double> scores = new java.util.HashMap<>();
        for (String item : items) {
            float[] vector = snapshot.items().get(item);
            if (vector != null) {
                scores.put(item, snapshot.profile().similarity(vector));
            }
        }
        return Map.copyOf(scores);
    }

    @Override
    public CompletionStage<Void> eraseUser(String user) {
        Checks.requireNonBlank(user, "userId");
        return submit(() -> {
            store.erase(user);
            waiting.forEach((key, pending) -> {
                if (key.userId().equals(user) && waiting.remove(key, pending)) {
                    pending.timer.cancel(false);
                }
            });
        });
    }

    @Override
    public CompletionStage<Void> removeItem(String item) {
        Checks.requireNonBlank(item, "itemId");
        return submit(() -> {
            store.remove(item, state -> purge(state, item));
            waiting.forEach((key, pending) -> {
                if (RankStore.matches(item, pending.event.itemId()) && waiting.remove(key, pending)) {
                    pending.timer.cancel(false);
                }
            });
        });
    }

    private UserState purge(UserState state, String item) {
        if (state == null) {
            return null;
        }
        var history = state.history().stream().filter(e -> !RankStore.matches(item, e.itemId())).toList();
        var evicted = state.evicted().stream().filter(e -> !RankStore.matches(item, e.itemId())).toList();
        if (history.size() == state.history().size() && evicted.size() == state.evicted().size()) {
            return state;
        }
        return updated(new UserState(history, evicted, state.profile()), null);
    }

    @Override
    public CompletionStage<Void> indexItem(String itemId, String text) {
        Checks.requireNonBlank(itemId, "itemId");
        Checks.requireNonBlank(text, "text");
        return submit(() -> {
            if (store.removed(itemId)) {
                throw new IllegalStateException("Retired item ID");
            }
            float[] vector = toUnitVector(settings.embedder().embed(text), itemId);
            store.put(itemId, vector);
            waiting.forEach((key, pending) -> {
                if (pending.event.itemId().equals(itemId)) {
                    applyPending(key, pending);
                }
            });
        });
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
        return submit(() -> {
            if (store.erased(userId) || store.removed(itemId)) {
                throw new IllegalStateException("Retired user or item ID");
            }
            if (isOutsideWindow(occurredAt, settings.clock().instant())) {
                throw new IllegalStateException("Interaction expired in the write queue");
            }
            if (store.items(List.of(itemId)).containsKey(itemId)) {
                apply(interaction);
            } else {
                defer(interaction);
            }
        });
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

        RankStore.Snapshot snapshot;
        try {
            snapshot = store.read(userId, List.of(ids), state -> updated(state, null));
        } catch (RankStore.Unavailable unavailable) {
            fallbacks.increment();
            System.getLogger(RankKit.class.getName()).log(System.Logger.Level.WARNING,
                    "Retaining candidate order: {0}", unavailable.getMessage());
            return new RankResult<>(Collections.unmodifiableList(original), Reason.STORAGE_UNAVAILABLE, 0);
        }
        if (snapshot.profile() == null || !snapshot.profile().usable()) {
            coldStarts.increment();
            return new RankResult<>(Collections.unmodifiableList(original), Reason.COLD_START, 0);
        }

        List<Scored> scored = new ArrayList<>();
        for (int i = 0; i < ids.length; i++) {
            float[] unitVector = snapshot.items().get(ids[i]);
            if (unitVector != null) {
                Candidate candidate = new Candidate(ids[i], i, snapshot.profile().similarity(unitVector));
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
        personalized.increment();
        return new RankResult<>(Collections.unmodifiableList(ranked), Reason.PERSONALIZED, scored.size());
    }

    @Override
    public void close() {
        if (Thread.currentThread() == writer || Thread.currentThread() == timer) {
            throw new IllegalStateException("Close RankKit outside worker callbacks");
        }
        drainAndClose();
    }

    private synchronized void drainAndClose() {
        if (writes.isShutdown()) {
            return;
        }
        drain(writes);
        drain(deadlines);
        try {
            waiting.forEach(this::expire);
            store.close();
        } finally {
            if (settings.ownsEmbedder()) {
                settings.embedder().close();
            }
        }
    }

    private static void drain(ThreadPoolExecutor executor) {
        executor.shutdown();
        boolean interrupted = false;
        while (!executor.isTerminated()) {
            try {
                executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private CompletionStage<Void> submit(Runnable write) {
        ensureOpen();
        try {
            return CompletableFuture.runAsync(write, writes).whenComplete((ignored, failure) -> {
                if (failure != null) {
                    failedWrites.increment();
                }
            }).minimalCompletionStage();
        } catch (RejectedExecutionException full) {
            failedWrites.increment();
            return CompletableFuture.failedStage(full);
        }
    }

    private void apply(Interaction interaction) {
        store.update(interaction.userId(), state -> updated(state, interaction));
    }

    private void defer(Interaction event) {
        EventKey key = new EventKey(event.userId(), event.eventId());
        if (waiting.containsKey(key)) {
            return;
        }
        if (waiting.size() >= CAPACITY) {
            throw new RejectedExecutionException("Too many interactions waiting for items");
        }
        Pending pending = new Pending(event);
        waiting.put(key, pending);
        pending.timer = deadlines.schedule(() -> expire(key, pending),
                settings.missingItemTimeoutNanos(), TimeUnit.NANOSECONDS);
        if (!(store instanceof MemoryStore) && !checkingRemoteItems) {
            checkingRemoteItems = true;
            scheduleRemoteCheck();
        }
    }

    // Another instance may index a missing item without going through this writer.
    private void scheduleRemoteCheck() {
        deadlines.schedule(() -> {
            if (writes.isShutdown()) {
                return;
            }
            submit(this::checkRemoteItems).whenComplete((ignored, failure) -> {
                if (failure != null && !writes.isShutdown()) {
                    System.getLogger(RankKit.class.getName()).log(System.Logger.Level.WARNING,
                            "Could not resolve pending items; retrying", failure);
                    scheduleRemoteCheck();
                }
            });
        }, Math.min(TimeUnit.MILLISECONDS.toNanos(200), settings.missingItemTimeoutNanos() / 2),
                TimeUnit.NANOSECONDS);
    }

    private void checkRemoteItems() {
        List<String> ids = waiting.values().stream().map(p -> p.event.itemId()).distinct().toList();
        if (!ids.isEmpty()) {
            var available = store.items(ids);
            waiting.forEach((key, pending) -> {
                if (available.containsKey(pending.event.itemId())) {
                    applyPending(key, pending);
                }
            });
        }
        checkingRemoteItems = !waiting.isEmpty();
        if (checkingRemoteItems) {
            scheduleRemoteCheck();
        }
    }

    private void applyPending(EventKey key, Pending pending) {
        if (waiting.remove(key, pending)) {
            boolean expired = pending.timer.getDelay(TimeUnit.NANOSECONDS) <= 0;
            pending.timer.cancel(false);
            if (expired || isOutsideWindow(pending.event.occurredAt(), settings.clock().instant())) {
                reportMissing(key);
            } else {
                try {
                    apply(pending.event);
                } catch (RuntimeException failure) {
                    reportMissing(key);
                    throw failure;
                }
            }
        }
    }

    private void expire(EventKey key, Pending pending) {
        if (waiting.remove(key, pending)) {
            reportMissing(key);
        }
    }

    private void reportMissing(EventKey key) {
        failedWrites.increment();
        try {
            settings.onMissingItem().accept(key.userId(), key.eventId());
        } catch (RuntimeException failure) {
            System.getLogger(RankKit.class.getName()).log(System.Logger.Level.ERROR,
                    "Missing-item handler failed", failure);
        }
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

        Map<String, float[]> vectors = store.items(retained.stream().map(Interaction::itemId).distinct().toList());
        Profile profile = Profile.compute(retained, vectors::get, settings.weights(),
                settings.halfLife(), now, settings.dimensions());
        return new UserState(retained, remembered, profile);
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
        if (writes.isShutdown()) {
            throw new IllegalStateException(
                    "RankKit for application '" + settings.applicationId() + "' is closed");
        }
    }

    private record Scored(int position, double score) {}

    private record EventKey(String userId, String eventId) {}

    @RequiredArgsConstructor
    private static final class Pending {
        private final Interaction event;
        private ScheduledFuture<?> timer;
    }
}
