package io.github.linlance07.rankkit;

import java.time.Clock;
import java.time.Duration;
import java.util.Map;

record Settings(
        String applicationId,
        Embedder embedder,
        int dimensions,
        Map<Action, Double> weights,
        Duration halfLife,
        Duration historyWindow,
        int historyLimit,
        ScoringStrategy scoringStrategy,
        Clock clock) {}
