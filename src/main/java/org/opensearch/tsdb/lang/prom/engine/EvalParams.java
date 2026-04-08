/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

/**
 * Immutable evaluation parameters for PromQL engine queries.
 *
 * @param startMs query start time in milliseconds
 * @param endMs query end time in milliseconds
 * @param stepMs step interval in milliseconds (0 for instant queries)
 * @param lookbackDeltaMs lookback delta override in milliseconds (0 = use default)
 * @param isInstantQuery true for instant queries, false for range queries
 */
public record EvalParams(long startMs, long endMs, long stepMs, long lookbackDeltaMs, boolean isInstantQuery) {

    /** Default lookback delta: 5 minutes in milliseconds. */
    public static final long DEFAULT_LOOKBACK_DELTA_MS = 300_000L;

    /**
     * Returns the effective lookback delta, using the default if none was specified.
     */
    public long effectiveLookbackDelta() {
        return lookbackDeltaMs > 0 ? lookbackDeltaMs : DEFAULT_LOOKBACK_DELTA_MS;
    }

    /**
     * Returns the evaluation timestamps for this query.
     * For instant queries, returns a single timestamp.
     * For range queries, returns timestamps at each step from start to end.
     */
    public long[] evalTimestamps() {
        if (isInstantQuery || stepMs <= 0) {
            return new long[] { startMs };
        }
        int count = (int) ((endMs - startMs) / stepMs) + 1;
        long[] timestamps = new long[count];
        for (int i = 0; i < count; i++) {
            timestamps[i] = startMs + (long) i * stepMs;
        }
        return timestamps;
    }
}
