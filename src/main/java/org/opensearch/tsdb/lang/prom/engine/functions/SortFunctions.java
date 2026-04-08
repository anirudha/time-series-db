/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */
package org.opensearch.tsdb.lang.prom.engine.functions;

import org.opensearch.tsdb.core.model.HistogramSample;
import org.opensearch.tsdb.core.model.Sample;
import org.opensearch.tsdb.lang.prom.common.FunctionType;
import org.opensearch.tsdb.lang.prom.engine.PromQLResult;
import org.opensearch.tsdb.query.aggregator.TimeSeries;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Sort functions: sort() and sort_desc().
 */
public class SortFunctions {

    private SortFunctions() {}

    public static void register(FunctionRegistry registry) {
        registry.register(FunctionType.SORT, (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            List<TimeSeries> sorted = new ArrayList<>();
            for (TimeSeries ts : children.getFirst().getSeries()) {
                if (!hasOnlyHistogramSamples(ts)) {
                    sorted.add(ts);
                }
            }
            sorted.sort(Comparator.comparingDouble(SortFunctions::getLatestValue));
            return PromQLResult.vector(sorted);
        });

        registry.register(FunctionType.SORT_DESC, (children, childNodes, params) -> {
            if (children.isEmpty()) return PromQLResult.empty();
            List<TimeSeries> sorted = new ArrayList<>();
            for (TimeSeries ts : children.getFirst().getSeries()) {
                if (!hasOnlyHistogramSamples(ts)) {
                    sorted.add(ts);
                }
            }
            sorted.sort(Comparator.comparingDouble(SortFunctions::getLatestValue).reversed());
            return PromQLResult.vector(sorted);
        });
    }

    /**
     * Check if a TimeSeries contains only histogram samples.
     */
    private static boolean hasOnlyHistogramSamples(TimeSeries ts) {
        if (ts.getSamples().size() == 0) return false;
        for (Sample sample : ts.getSamples()) {
            if (!(sample instanceof HistogramSample)) {
                return false;
            }
        }
        return true;
    }

    private static double getLatestValue(TimeSeries ts) {
        if (ts.getSamples().size() == 0) return Double.NaN;
        return ts.getSamples().getValue(ts.getSamples().size() - 1);
    }
}
