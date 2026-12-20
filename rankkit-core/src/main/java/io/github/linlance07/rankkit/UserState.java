package io.github.linlance07.rankkit;

import java.time.Instant;
import java.util.List;

/**
 * A user's interactions and the profile computed from them. Both lists are oldest first.
 * {@code history} holds the interactions that count. {@code evicted} holds older interactions
 * that no longer count but are remembered, so that retries of them are ignored.
 */
public record UserState(List<Interaction> history, List<Interaction> evicted, Profile profile) {

    public Instant oldestActivity() {
        return history.get(0).occurredAt();
    }

    boolean contains(String eventId) {
        return contains(history, eventId) || contains(evicted, eventId);
    }

    private static boolean contains(List<Interaction> interactions, String eventId) {
        for (Interaction interaction : interactions) {
            if (interaction.eventId().equals(eventId)) {
                return true;
            }
        }
        return false;
    }
}
