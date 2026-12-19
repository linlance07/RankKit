package io.github.linlance07.rankkit;

/**
 * A candidate that RankKit can score, because its item is indexed and the user has a profile.
 *
 * @param itemId the candidate's item ID
 * @param position the candidate's index in the list passed to {@code rank}
 * @param similarity how closely the item matches the user's interests, from -1 to 1
 */
public record Candidate(String itemId, int position, double similarity) {}
