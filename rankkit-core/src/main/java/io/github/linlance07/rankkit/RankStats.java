package io.github.linlance07.rankkit;

/** Per-instance counters and instantaneous queue depths. Never includes user or item data. */
public record RankStats(long personalized, long coldStarts, long storageFallbacks,
        long failedWrites, int queueDepth, int pendingItems, long retries, long deadLetters,
        long rankingBytesRead) {}
