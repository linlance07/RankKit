package io.github.linlance07.rankkit;

import java.time.Instant;
import java.util.Comparator;

public record Interaction(String eventId, String userId, String itemId, Action action, Instant occurredAt) {

    /** Oldest first. The event ID breaks ties, so the order never depends on arrival order. */
    static final Comparator<Interaction> CHRONOLOGICAL =
            Comparator.comparing(Interaction::occurredAt).thenComparing(Interaction::eventId);
}
