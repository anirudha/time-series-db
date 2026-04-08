/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine;

import org.opensearch.tsdb.lang.prom.promql.plan.nodes.FetchPlanNode;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.List;
import java.util.Map;

/**
 * Interface for fetching raw time series samples from storage.
 * The PromQL engine uses this to retrieve data for leaf FetchPlanNode evaluations.
 */
public interface StorageAdapter {

    /**
     * Fetches raw samples from storage using map-based matchers (legacy).
     */
    List<TimeSeries> fetchSamples(String metricName, Map<String, FetchPlanNode.LabelMatcherInfo> labelMatchers, long startMs, long endMs);

    /**
     * Fetches raw samples using list-based matchers (supports multiple matchers per label).
     * Default implementation delegates to the map-based method.
     */
    default List<TimeSeries> fetchSamplesWithList(
        String metricName,
        List<FetchPlanNode.LabelMatcherInfo> labelMatcherList,
        long startMs,
        long endMs
    ) {
        // Build map from list for backward compatibility
        java.util.LinkedHashMap<String, FetchPlanNode.LabelMatcherInfo> map = new java.util.LinkedHashMap<>();
        if (labelMatcherList != null) {
            for (FetchPlanNode.LabelMatcherInfo m : labelMatcherList) {
                map.put(m.getLabelName(), m);
            }
        }
        return fetchSamples(metricName, map, startMs, endMs);
    }
}
