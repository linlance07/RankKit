package io.github.linlance07.rankkit;

/**
 * Scores candidates for ranking. Higher scores move earlier.
 *
 * <p>RankKit calls the strategy only for candidates it can score, keeps every other candidate in
 * its original position, and keeps the original order of candidates with equal scores.
 * Implementations must be safe to call from multiple threads and return finite scores.
 */
@FunctionalInterface
public interface ScoringStrategy {

    /** Ranks by similarity to the user's interests. The default. */
    ScoringStrategy SIMILARITY = Candidate::similarity;

    /**
     * Scores one candidate.
     *
     * @param candidate the candidate to score
     * @return a finite score
     */
    double score(Candidate candidate);
}
