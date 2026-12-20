package io.github.linlance07.rankkit;

import java.util.List;

/**
 * The outcome of {@link RankKit#rankDetailed}.
 *
 * @param items the candidates in their new order, as an unmodifiable list
 * @param reason why the list has this order
 * @param scoredCount how many candidates were scored; the rest kept their positions
 * @param <T> the application's own item type
 */
public record RankResult<T>(List<T> items, Reason reason, int scoredCount) {

    /** Why a list has its order. */
    public enum Reason {

        /** The user's interests ordered the scored candidates. */
        PERSONALIZED,

        /**
         * The user has no usable profile, so the original order was kept. The user is new, has no
         * interactions within the history window, or has interests that cancel out.
         */
        COLD_START,

        /** Storage was unavailable or exceeded its read deadline. Original ordering preserved. */
        STORAGE_UNAVAILABLE
    }
}
