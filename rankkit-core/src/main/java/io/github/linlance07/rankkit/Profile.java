package io.github.linlance07.rankkit;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * A user's interests: the sum of the unit vectors of the items they interacted with, each
 * multiplied by its action's weight and halved for every half-life since it happened.
 *
 * <p>Ranking uses only the direction of the vector. A norm of 0 means there is no direction.
 */
public record Profile(float[] vector, double norm) {

    /** A sum shorter than this fraction of its total weight is treated as having no direction. */
    private static final double MIN_RELATIVE_NORM = 1e-6;

    static Profile compute(
            List<Interaction> history,
            Function<String, float[]> unitVectors,
            Map<Action, Double> weights,
            Duration halfLife,
            Instant now,
            int dimensions) {
        double[] sum = new double[dimensions];
        double totalWeight = 0;
        double halfLifeSeconds = seconds(halfLife);
        for (Interaction interaction : history) {
            float[] item = unitVectors.apply(interaction.itemId());
            if (item == null) {
                continue;
            }
            double age = Math.max(0, seconds(Duration.between(interaction.occurredAt(), now)));
            double weight = weights.get(interaction.action()) * Math.pow(2, -age / halfLifeSeconds);
            for (int d = 0; d < dimensions; d++) {
                sum[d] += weight * item[d];
            }
            totalWeight += weight;
        }

        float[] vector = new float[dimensions];
        double squares = 0;
        for (int d = 0; d < dimensions; d++) {
            vector[d] = (float) sum[d];
            squares += (double) vector[d] * vector[d];
        }
        double norm = Math.sqrt(squares);
        // Interests that cancel each other out leave no direction to rank by.
        return new Profile(vector, norm > totalWeight * MIN_RELATIVE_NORM ? norm : 0);
    }

    boolean usable() {
        return norm > 0;
    }

    /** Returns the cosine similarity between this profile and an item's unit vector. */
    double similarity(float[] unitVector) {
        double dot = 0;
        for (int d = 0; d < vector.length; d++) {
            dot += (double) vector[d] * unitVector[d];
        }
        return dot / norm;
    }

    private static double seconds(Duration duration) {
        return duration.getSeconds() + duration.getNano() / 1e9;
    }
}
